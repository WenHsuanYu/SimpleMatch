#include "simplematch/matching/runtime/matching_runtime.hpp"

#include <array>
#include <atomic>
#include <barrier>
#include <chrono>
#include <csignal>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <semaphore>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "simplematch/matching/core/deterministic_matching_core.hpp"
#include "simplematch/matching/runtime/matching_runtime_supervisor.hpp"

#include <gtest/gtest.h>

#include "matching_test_support.hpp"
#include "../src/matching_startup.hpp"

namespace simplematch::matching {
namespace {
template <typename Install>
bool startup_rejected(const Install& install, startup::SignalHandler handler) {
  try {
    startup::install_shutdown_signals(install, handler);
  } catch (const std::runtime_error&) {
    return true;
  }
  return false;
}

TEST(MatchingStartupTest, FailedSecondSignalRegistrationRestoresFirstHandler) {
  using startup::SignalHandler;
  const SignalHandler previous = +[](int) {};
  const SignalHandler requested = +[](int) {};
  SignalHandler installed = previous;
  std::vector<std::pair<int, SignalHandler>> attempts;
  const auto install = [&](int signal, SignalHandler handler) -> SignalHandler {
    attempts.emplace_back(signal, handler);
    if (signal == SIGTERM) {
      return SIG_ERR;
    }
    return std::exchange(installed, handler);
  };

  EXPECT_TRUE(startup_rejected(install, requested));
  const std::vector<std::pair<int, SignalHandler>> expected{
      {SIGINT, requested}, {SIGTERM, requested}, {SIGINT, previous}};
  EXPECT_EQ(std::make_pair(installed, attempts), std::make_pair(previous, expected));
}

TEST(MatchingStartupTest, FailedFirstRegistrationDoesNotInstallSecondHandler) {
  std::vector<int> signals;
  const auto install = [&](int signal, startup::SignalHandler) -> startup::SignalHandler {
    signals.push_back(signal);
    return SIG_ERR;
  };

  EXPECT_TRUE(startup_rejected(install, +[](int) {}));
  EXPECT_EQ(signals, std::vector<int>{SIGINT});
}

constexpr auto kLaunchBarrierParticipants = 3;

constexpr auto kRestingBuyQuantityShares = 100;
constexpr auto kFixtureLimitPriceUnits = 1'000'000;
constexpr auto kIocSellQuantityShares = 150;
constexpr int kTwoSlotInputCapacity = 2;
constexpr int kThreadReleaseTimeoutSeconds = 10;
constexpr int kHandshakeTimeoutSeconds = 2;
constexpr int kSupervisorStartupTimeoutSeconds = 10;
constexpr int kSupervisorDrainTimeoutSeconds = 10;
constexpr int kLongShutdownTimeoutSeconds = 10;
constexpr int kShutdownTimeoutSeconds = 2;
constexpr int kExtendedShutdownTimeoutSeconds = 5;
constexpr int kStopObservationTimeoutSeconds = 5;

CoreUuid uuid(std::string_view value) {
  return test_support::checked_optional(CoreUuid::parse(value));
}

CoreInstrument instrument() {
  return test_support::checked_optional(CoreInstrument::create("XTAI", "2330"));
}

MatchingCommandContext context() {
  return test_support::checked_optional(MatchingCommandContext::create(
      MatchingCommandContext::ArtifactIdentityView{"2026-08-11:aaaaaaaa"},
      MatchingCommandContext::TradingSessionIdView{"2026-08-11-regular"},
      MatchingCommandContext::RoutingAlgorithmVersionView{"stable-least-loaded-v1"}, 0));
}

CoreCommand order(std::string_view command_id, std::string_view order_id) {
  return CoreCommand::new_order(
      context(),
      {.command_id = uuid(command_id),
       .order_id = uuid(order_id),
       .account_id = uuid("0198a001-0000-7000-8000-0000000000aa"),
       .instrument = instrument(),
       .side = CoreSide::kBuy,
       .quantity = ShareQuantity(kRestingBuyQuantityShares),
       .limit_price = FixedPrice(kFixtureLimitPriceUnits),
       .order_type = CoreOrderType::kLimit,
       .time_in_force = CoreTimeInForce::kRod});
}

CoreCommand ioc_sell(std::string_view command_id, std::string_view order_id) {
  return CoreCommand::new_order(
      context(),
      {.command_id = uuid(command_id),
       .order_id = uuid(order_id),
       .account_id = uuid("0198a001-0000-7000-8000-0000000000aa"),
       .instrument = instrument(),
       .side = CoreSide::kSell,
       .quantity = ShareQuantity(kIocSellQuantityShares),
       .limit_price = FixedPrice(kFixtureLimitPriceUnits),
       .order_type = CoreOrderType::kLimit,
       .time_in_force = CoreTimeInForce::kIoc});
}

std::unique_ptr<DeterministicMatchingCore> core() {
  return std::make_unique<DeterministicMatchingCore>(
      std::vector<CoreInstrument>{instrument()}, 1, 0);
}


class AlwaysPinnedAffinity final : public RuntimeCpuAffinity {
public:
  bool pin_current_thread() override {
    ++pin_calls_;
    return true;
  }

 private:
  int pin_calls_{};
};

class RefusingAffinity final : public RuntimeCpuAffinity {
public:
  bool pin_current_thread() override { return false; }
};

class BlockingStartupAffinity final : public RuntimeCpuAffinity {
 public:
  BlockingStartupAffinity(std::binary_semaphore& pin_entered,
                          std::binary_semaphore& allow_pin)
      : pin_entered_(pin_entered), allow_pin_(allow_pin) {}

  bool pin_current_thread() override {
    pin_entered_.release();
    return allow_pin_.try_acquire_for(std::chrono::seconds(kThreadReleaseTimeoutSeconds));
  }

 private:
  std::binary_semaphore& pin_entered_;
  std::binary_semaphore& allow_pin_;
};

// Exiting the writer thread destroys TLS after writer_loop() marks it stopped.
class ExitNotifyingAffinity final : public RuntimeCpuAffinity {
 public:
  explicit ExitNotifyingAffinity(std::binary_semaphore& writer_exited)
      : writer_exited_(writer_exited) {}

  bool pin_current_thread() override {
    struct ExitSignal final {
      explicit ExitSignal(std::binary_semaphore& signal) : signal_(signal) {}
      ExitSignal(const ExitSignal&) = delete;
      ExitSignal& operator=(const ExitSignal&) = delete;
      ExitSignal(ExitSignal&&) = delete;
      ExitSignal& operator=(ExitSignal&&) = delete;
      ~ExitSignal() { signal_.release(); }

     private:
      std::binary_semaphore& signal_;
    };
    thread_local std::optional<ExitSignal> exit_signal;
    exit_signal.emplace(writer_exited_);
    return true;
  }

 private:
  std::binary_semaphore& writer_exited_;
};


bool wait_for_output(const MatchingRuntime &runtime, std::size_t count) {
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (std::chrono::steady_clock::now() < deadline) {
    if (runtime.output_size() >= count) {
      return true;
    }
    std::this_thread::yield();
  }
  return runtime.output_size() >= count;
}

RuntimeSupervisorOptions sanitizer_tolerant_supervisor_options() {
  RuntimeSupervisorOptions options;
  options.startup_timeout = std::chrono::seconds(kSupervisorStartupTimeoutSeconds);
  options.output_drain_timeout = std::chrono::seconds(kSupervisorDrainTimeoutSeconds);
  return options;
}

TEST(MatchingRuntimeSupervisorTest, KeepsWriterParkedUntilStartupGateIsReleased) {

  auto affinity = std::make_unique<AlwaysPinnedAffinity>();
  MatchingRuntime runtime(core(), kTwoSlotInputCapacity);
  MatchingRuntimeSupervisor supervisor(
      runtime, std::move(affinity), sanitizer_tolerant_supervisor_options());

  const auto command = order(
      "0198a001-0000-7000-8000-000000000021",
      "0198a001-0000-7000-8000-000000000031");
  ASSERT_TRUE(runtime.submit(command));
  ASSERT_TRUE(supervisor.start());
  EXPECT_EQ(supervisor.state(), MatchingRuntimeSupervisorState::kParked);
  EXPECT_EQ(runtime.input_size(), 1U);
  EXPECT_EQ(runtime.output_size(), 0U);

  ASSERT_TRUE(supervisor.release_startup());
  ASSERT_TRUE(wait_for_output(runtime, 2))
      << "state=" << static_cast<int>(supervisor.state())
      << ", failure=" << supervisor.failure_reason()
      << ", input_size=" << runtime.input_size()
      << ", output_size=" << runtime.output_size();
  const auto event = runtime.take_output();
  const auto end = runtime.take_output();
  ASSERT_TRUE(event.has_value());
  ASSERT_TRUE(end.has_value());
  const auto& frame = std::get<RuntimeEventOutput>(test_support::checked_optional(event));
  const auto& marker = std::get<RuntimeEndOfInput>(test_support::checked_optional(end));
  EXPECT_EQ(frame.input_sequence, 0U);
  EXPECT_EQ(frame.output_index, 0U);
  EXPECT_EQ(frame.event.type, CoreEventType::kOrderRested);
  EXPECT_EQ(frame.event.order_id, command.new_order().order_id);
  EXPECT_EQ(marker.input_sequence, 0U);
  EXPECT_EQ(marker.output_count, 1U);
  supervisor.shutdown(std::chrono::seconds(kLongShutdownTimeoutSeconds));
  EXPECT_EQ(supervisor.state(), MatchingRuntimeSupervisorState::kStopped);
  EXPECT_EQ(runtime.input_size(), 0U);
  EXPECT_EQ(runtime.output_size(), 0U);
}

TEST(MatchingRuntimeSupervisorTest, ConvertsWriterPinFailureIntoTerminalFailure) {

  MatchingRuntime runtime(core(), kTwoSlotInputCapacity);
  MatchingRuntimeSupervisor supervisor(
      runtime,

      std::make_unique<RefusingAffinity>(),
      RuntimeSupervisorOptions{});

  EXPECT_FALSE(supervisor.start());
  EXPECT_EQ(supervisor.state(), MatchingRuntimeSupervisorState::kFailedClosed);
  EXPECT_EQ(supervisor.failure_reason(), "MATCHING_WRITER_CPU_AFFINITY_FAILED");
}

TEST(MatchingRuntimeSupervisorTest, TerminalAlertStopsTheWriterWithoutUsingADataRing) {

  MatchingRuntime runtime(core(), kTwoSlotInputCapacity);
  MatchingRuntimeSupervisor supervisor(
      runtime, std::make_unique<AlwaysPinnedAffinity>(),
      RuntimeSupervisorOptions{});

  ASSERT_TRUE(supervisor.start());
  ASSERT_TRUE(supervisor.release_startup());
  supervisor.fail_closed("TEST_TERMINAL_ALERT");
  supervisor.fail_closed("TEST_SECONDARY_FAILURE");
  ASSERT_TRUE(supervisor.wait_until_stopped(std::chrono::seconds(2)));
  EXPECT_EQ(supervisor.state(), MatchingRuntimeSupervisorState::kFailedClosed);
  EXPECT_EQ(supervisor.failure_reason(), "TEST_TERMINAL_ALERT");
}

TEST(MatchingRuntimeSupervisorTest,
     ConcurrentLifecycleCallersCannotRaceStartupAndShutdown) {
  constexpr auto kConcurrentLifecycleAttempts = 8;
  for (int attempt = 0; attempt < kConcurrentLifecycleAttempts; ++attempt) {

    MatchingRuntime runtime(core(), kTwoSlotInputCapacity);
    MatchingRuntimeSupervisor supervisor(
        runtime, std::make_unique<AlwaysPinnedAffinity>(),
        sanitizer_tolerant_supervisor_options());
    std::barrier launch{kLaunchBarrierParticipants};
    std::exception_ptr startup_failure;
    std::exception_ptr shutdown_failure;
    std::jthread starter([&] {
      launch.arrive_and_wait();
      try {
        static_cast<void>(supervisor.start());
      } catch (...) {
        startup_failure = std::current_exception();
      }
    });
    std::jthread stopper([&] {
      launch.arrive_and_wait();
      try {
        supervisor.shutdown(std::chrono::seconds(kShutdownTimeoutSeconds));
      } catch (...) {
        shutdown_failure = std::current_exception();
      }
    });
    launch.arrive_and_wait();
    starter.join();
    stopper.join();
    EXPECT_EQ(startup_failure, nullptr);
    EXPECT_EQ(shutdown_failure, nullptr);
    supervisor.shutdown(std::chrono::seconds(kShutdownTimeoutSeconds));
    EXPECT_EQ(supervisor.state(), MatchingRuntimeSupervisorState::kStopped);
  }
}

TEST(MatchingRuntimeSupervisorTest,
     ConcurrentShutdownDuringStartupDoesNotInventAStartupFailure) {

  MatchingRuntime runtime(core(), kTwoSlotInputCapacity);
  std::binary_semaphore pin_entered{0};
  std::binary_semaphore allow_pin{0};
  MatchingRuntimeSupervisor supervisor(
      runtime,
      std::make_unique<BlockingStartupAffinity>(pin_entered, allow_pin),
      sanitizer_tolerant_supervisor_options());

  bool started = true;
  std::jthread starter([&] { started = supervisor.start(); });
  const bool writer_pinning =
      pin_entered.try_acquire_for(std::chrono::seconds(2));
  std::jthread stopper([&] { supervisor.shutdown(std::chrono::seconds(kLongShutdownTimeoutSeconds)); });

  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(2);
  while (supervisor.state() != MatchingRuntimeSupervisorState::kQuiescing &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::yield();
  }
  const bool shutdown_started =
      supervisor.state() == MatchingRuntimeSupervisorState::kQuiescing;
  allow_pin.release();
  starter.join();
  const auto state_after_cancel = supervisor.state();
  const auto reason_after_cancel = supervisor.failure_reason();
  stopper.join();

  EXPECT_TRUE(writer_pinning);
  EXPECT_TRUE(shutdown_started);
  EXPECT_FALSE(started);
  EXPECT_TRUE(state_after_cancel == MatchingRuntimeSupervisorState::kQuiescing ||
              state_after_cancel == MatchingRuntimeSupervisorState::kStopped);
  EXPECT_TRUE(reason_after_cancel.empty());
  EXPECT_EQ(supervisor.state(), MatchingRuntimeSupervisorState::kStopped);
}

TEST(MatchingRuntimeSupervisorTest,
     ConcurrentWaitersCannotJoinTheSameWriterTwice) {

  MatchingRuntime runtime(core(), kTwoSlotInputCapacity);
  std::binary_semaphore writer_exited{0};
  MatchingRuntimeSupervisor supervisor(
      runtime,
      std::make_unique<ExitNotifyingAffinity>(writer_exited),
      sanitizer_tolerant_supervisor_options());
  ASSERT_TRUE(supervisor.start());
  ASSERT_TRUE(supervisor.release_startup());
  supervisor.fail_closed("MATCHING_TEST_CONCURRENT_JOIN");
  const bool writer_stopped =
      writer_exited.try_acquire_for(std::chrono::seconds(5));

  std::barrier launch{kLaunchBarrierParticipants};
  std::counting_semaphore<2> calling_wait{0};
  struct WaiterResult {
    bool stopped{};
    std::exception_ptr failure;
  };
  std::array<WaiterResult, 2> results{};
  const auto wait = [&](WaiterResult& result) {
    launch.arrive_and_wait();
    calling_wait.release();
    try {
      result.stopped =
          supervisor.wait_until_stopped(std::chrono::seconds(kStopObservationTimeoutSeconds));
    } catch (...) {
      result.failure = std::current_exception();
    }
  };
  std::jthread first([&] { wait(results.front()); });
  std::jthread second([&] { wait(results.back()); });
  launch.arrive_and_wait();
  const bool first_calling = calling_wait.try_acquire_for(std::chrono::seconds(kHandshakeTimeoutSeconds));
  const bool second_calling = calling_wait.try_acquire_for(std::chrono::seconds(kHandshakeTimeoutSeconds));
  first.join();
  second.join();

  EXPECT_TRUE(writer_stopped);
  EXPECT_TRUE(first_calling && second_calling);
  for (const auto& result : results) {
    EXPECT_EQ(result.failure, nullptr);
    EXPECT_TRUE(result.stopped);
  }
  EXPECT_EQ(supervisor.state(), MatchingRuntimeSupervisorState::kFailedClosed);
  EXPECT_EQ(supervisor.failure_reason(), "MATCHING_TEST_CONCURRENT_JOIN");
}

TEST(MatchingRuntimeSupervisorTest,
     ExternalEffectGuardDelaysTerminalTransitionWithoutBlockingFailure) {
  static_assert(!std::is_copy_constructible_v<
                MatchingRuntimeSupervisor::ExternalEffectPermit>);
  static_assert(!std::is_copy_assignable_v<
                MatchingRuntimeSupervisor::ExternalEffectPermit>);
  static_assert(std::is_nothrow_move_constructible_v<
                MatchingRuntimeSupervisor::ExternalEffectPermit>);
  static_assert(std::is_nothrow_move_assignable_v<
                MatchingRuntimeSupervisor::ExternalEffectPermit>);
  static_assert(std::is_nothrow_destructible_v<
                MatchingRuntimeSupervisor::ExternalEffectPermit>);

  MatchingRuntime runtime(core(), kTwoSlotInputCapacity);
  MatchingRuntimeSupervisor supervisor(runtime,
                                       std::make_unique<AlwaysPinnedAffinity>(),
                                       sanitizer_tolerant_supervisor_options());

  ASSERT_FALSE(supervisor.try_begin_external_effect().has_value());
  ASSERT_TRUE(supervisor.start());
  ASSERT_FALSE(supervisor.try_begin_external_effect().has_value());
  ASSERT_TRUE(supervisor.release_startup());
  auto effect = supervisor.try_begin_external_effect();
  ASSERT_TRUE(effect.has_value());
  auto transferred = std::move(effect);
  effect.reset();

  // A reentrant failure must close admission without waiting for the effect.
  supervisor.fail_closed("MATCHING_TEST_EXTERNAL_EFFECT_FAILURE");
  EXPECT_EQ(supervisor.state(), MatchingRuntimeSupervisorState::kFailing);
  EXPECT_FALSE(supervisor.try_begin_external_effect().has_value());
  supervisor.fail_closed("MATCHING_TEST_LATE_FAILURE");
  EXPECT_EQ(supervisor.failure_reason(),
            "MATCHING_TEST_EXTERNAL_EFFECT_FAILURE");
  EXPECT_EQ(supervisor.state(), MatchingRuntimeSupervisorState::kFailing);

  transferred.reset();
  EXPECT_EQ(supervisor.state(), MatchingRuntimeSupervisorState::kFailedClosed);
  EXPECT_FALSE(supervisor.try_begin_external_effect().has_value());
  ASSERT_TRUE(supervisor.wait_until_stopped(std::chrono::seconds(2)));
  supervisor.shutdown(std::chrono::seconds(kShutdownTimeoutSeconds));
  EXPECT_EQ(supervisor.state(), MatchingRuntimeSupervisorState::kFailedClosed);
  EXPECT_EQ(supervisor.failure_reason(),
            "MATCHING_TEST_EXTERNAL_EFFECT_FAILURE");
}

TEST(MatchingRuntimeSupervisorTest,
     ShutdownDoesNotReportStoppedWithExternalEffectStillInFlight) {

  MatchingRuntime runtime(core(), kTwoSlotInputCapacity);
  MatchingRuntimeSupervisor supervisor(runtime,
                                       std::make_unique<AlwaysPinnedAffinity>(),
                                       sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(supervisor.start());
  ASSERT_TRUE(supervisor.release_startup());
  auto effect = supervisor.try_begin_external_effect();
  ASSERT_TRUE(effect.has_value());

  supervisor.shutdown(std::chrono::seconds(kExtendedShutdownTimeoutSeconds));
  EXPECT_EQ(supervisor.state(), MatchingRuntimeSupervisorState::kQuiescing);
  effect.reset();
  EXPECT_EQ(supervisor.state(), MatchingRuntimeSupervisorState::kStopped);
}

TEST(MatchingRuntimeTest, BoundedInputRingNeverOverwritesAnUnreadCommand) {

  MatchingRuntime runtime(core(), 1);

  const auto first = order(
      "0198a001-0000-7000-8000-000000000001",
      "0198a001-0000-7000-8000-000000000011");
  EXPECT_TRUE(runtime.submit(first));
  EXPECT_FALSE(runtime.submit(order(
      "0198a001-0000-7000-8000-000000000002",
      "0198a001-0000-7000-8000-000000000012")));
  EXPECT_EQ(runtime.input_size(), 1U);
  EXPECT_EQ(runtime.process_one(), MatchingRuntimeResult{MatchingRuntimeStep::kProcessed});
  EXPECT_EQ(runtime.input_size(), 0U);
  EXPECT_EQ(runtime.output_size(), 2U);
  const auto event = runtime.take_output();
  const auto end = runtime.take_output();
  ASSERT_TRUE(event.has_value());
  ASSERT_TRUE(end.has_value());
  const auto &framed_event = std::get<RuntimeEventOutput>(test_support::checked_optional(event));
  const auto &framed_end = std::get<RuntimeEndOfInput>(test_support::checked_optional(end));
  EXPECT_EQ(framed_event.input_sequence, 0U);
  EXPECT_EQ(framed_event.output_index, 0U);
  EXPECT_EQ(framed_event.event.type, CoreEventType::kOrderRested);
  EXPECT_EQ(framed_event.event.order_id, first.new_order().order_id);
  EXPECT_EQ(framed_end.input_sequence, 0U);
  EXPECT_EQ(framed_end.output_count, 1U);

  const auto metrics = runtime.metrics();
  EXPECT_EQ(metrics.input_capacity, 1U);
  EXPECT_EQ(metrics.input_occupancy, 0U);
  EXPECT_EQ(metrics.input_high_watermark, 1U);
  EXPECT_EQ(metrics.output_capacity, 4U);
  EXPECT_EQ(metrics.output_occupancy, 0U);
  EXPECT_EQ(metrics.output_high_watermark, 2U);
}

TEST(MatchingRuntimeTest, DoesNotConsumeInputSequenceWhenTheRingIsFull) {

  MatchingRuntime runtime(core(), 1);

  ASSERT_TRUE(runtime.submit(order(
      "0198a001-0000-7000-8000-000000000007",
      "0198a001-0000-7000-8000-000000000017")));
  EXPECT_FALSE(runtime.submit(order(
      "0198a001-0000-7000-8000-000000000008",
      "0198a001-0000-7000-8000-000000000018")));

  ASSERT_EQ(runtime.process_one(), MatchingRuntimeResult{MatchingRuntimeStep::kProcessed});
  ASSERT_TRUE(runtime.take_output().has_value());
  ASSERT_TRUE(runtime.take_output().has_value());

  const auto sequence = runtime.submit(order(
      "0198a001-0000-7000-8000-000000000009",
      "0198a001-0000-7000-8000-000000000019"));
  ASSERT_TRUE(sequence.has_value());
  EXPECT_EQ(test_support::checked_optional(sequence), 1U);
}

TEST(MatchingRuntimeTest, FramesConsecutiveInputsAndAMultiEventBurst) {

  MatchingRuntime runtime(core(), kTwoSlotInputCapacity);
  ASSERT_TRUE(runtime.submit(order(
      "0198a001-0000-7000-8000-000000000005",
      "0198a001-0000-7000-8000-000000000015")));
  ASSERT_EQ(runtime.process_one(), MatchingRuntimeResult{MatchingRuntimeStep::kProcessed});
  ASSERT_TRUE(runtime.take_output().has_value());
  const auto first_end = runtime.take_output();
  ASSERT_TRUE(first_end.has_value());
  EXPECT_EQ(std::get<RuntimeEndOfInput>(test_support::checked_optional(first_end)).input_sequence, 0U);

  ASSERT_TRUE(runtime.submit(ioc_sell(
      "0198a001-0000-7000-8000-000000000006",
      "0198a001-0000-7000-8000-000000000016")));
  ASSERT_EQ(runtime.process_one(), MatchingRuntimeResult{MatchingRuntimeStep::kProcessed});
  const auto first_event = runtime.take_output();
  const auto second_event = runtime.take_output();
  const auto second_end = runtime.take_output();

  ASSERT_TRUE(first_event.has_value());
  ASSERT_TRUE(second_event.has_value());
  ASSERT_TRUE(second_end.has_value());
  const auto &first = std::get<RuntimeEventOutput>(test_support::checked_optional(first_event));
  const auto &second = std::get<RuntimeEventOutput>(test_support::checked_optional(second_event));
  const auto &end = std::get<RuntimeEndOfInput>(test_support::checked_optional(second_end));
  EXPECT_EQ(first.input_sequence, 1U);
  EXPECT_EQ(first.output_index, 0U);
  EXPECT_EQ(second.input_sequence, 1U);
  EXPECT_EQ(second.output_index, 1U);
  EXPECT_EQ(end.input_sequence, 1U);
  EXPECT_EQ(end.output_count, 2U);
}

TEST(MatchingRuntimeTest, RoundsCompleteEventBurstAndMarkerWithoutOverflow) {
  EXPECT_EQ(matching_output_ring_capacity(1), 2U);
  EXPECT_EQ(matching_output_ring_capacity(7), 8U);
  EXPECT_EQ(matching_output_ring_capacity(8), 16U);
  EXPECT_THROW((void)matching_output_ring_capacity(std::numeric_limits<std::size_t>::max()),
               std::invalid_argument);
}

TEST(MatchingRuntimeTest, RejectsMissingCore) {


  EXPECT_THROW(MatchingRuntime(nullptr, 1), std::invalid_argument);
}

TEST(MatchingRuntimeTest, OutputBackpressureLeavesTheInputCommandUnconsumed) {

  MatchingRuntime runtime(core(), 1);
  ASSERT_TRUE(runtime.submit(order(
      "0198a001-0000-7000-8000-000000000003",
      "0198a001-0000-7000-8000-000000000013")));
  ASSERT_EQ(runtime.process_one(), MatchingRuntimeResult{MatchingRuntimeStep::kProcessed});
  EXPECT_EQ(runtime.output_size(), 2U);

  ASSERT_TRUE(runtime.submit(CoreCommand::open(
      context(), uuid("0198a001-0000-7000-8000-000000000004"), 5)));

  EXPECT_EQ(runtime.process_one(), MatchingRuntimeResult{MatchingRuntimeStep::kOutputBackpressured});
  EXPECT_EQ(runtime.input_size(), 1U);
  ASSERT_TRUE(runtime.take_output().has_value());
  ASSERT_TRUE(runtime.take_output().has_value());

  EXPECT_EQ(runtime.process_one(), MatchingRuntimeResult{MatchingRuntimeStep::kProcessed});
  EXPECT_EQ(runtime.input_size(), 0U);
  const auto end = runtime.take_output();
  ASSERT_TRUE(end.has_value());
  ASSERT_TRUE(std::holds_alternative<RuntimeEndOfInput>(test_support::checked_optional(end)));
  EXPECT_EQ(std::get<RuntimeEndOfInput>(test_support::checked_optional(end)).output_count, 0U);
}


} // namespace
} // namespace simplematch::matching
