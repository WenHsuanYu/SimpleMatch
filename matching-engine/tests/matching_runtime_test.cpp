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
#include "simplematch/matching/runtime/partition_ownership_permit.hpp"

#ifdef __linux__
#include <sched.h>
#endif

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

constexpr auto kSecondSubmitterCheck = 2;
constexpr auto kLaunchBarrierParticipants = 3;

constexpr auto kRestingBuyQuantityShares = 100;
constexpr auto kFixtureLimitPriceUnits = 1'000'000;
constexpr auto kIocSellQuantityShares = 150;
constexpr int kTwoSlotInputCapacity = 2;
constexpr int kFixtureOutputCapacity = 4;
constexpr int kFixtureLeaseFenceSeconds = 5;
constexpr int kThreadReleaseTimeoutSeconds = 10;
constexpr int kBlockedCallbackReleaseTimeoutSeconds = 5;
constexpr int kHandshakeTimeoutSeconds = 2;
constexpr int kInterleavingWaitTimeoutSeconds = 3;
constexpr int kInterleavingReleaseTimeoutSeconds = 10;
constexpr int kSupervisorStartupTimeoutSeconds = 10;
constexpr int kSupervisorDrainTimeoutSeconds = 10;
constexpr int kLongShutdownTimeoutSeconds = 10;
constexpr int kShutdownTimeoutSeconds = 2;
constexpr int kExtendedShutdownTimeoutSeconds = 5;
constexpr int kStopObservationTimeoutSeconds = 5;
constexpr int kIncompleteStopTimeoutMillis = 40;
constexpr int kShortObserverReleaseTimeoutSeconds = 2;

CoreUuid uuid(std::string_view value) {
  return test_support::checked_optional(CoreUuid::parse(value));
}

CoreInstrument instrument() {
  return test_support::checked_optional(CoreInstrument::create("XTAI", "2330"));
}

MatchingCommandContext context() {
  return test_support::checked_optional(MatchingCommandContext::create(
             "2026-08-11:aaaaaaaa", "2026-08-11-regular", "stable-least-loaded-v1", 0));
}

CoreCommand order(std::string_view command_id, std::string_view order_id) {
  return CoreCommand::new_order(context(), uuid(command_id), uuid(order_id),
                                uuid("0198a001-0000-7000-8000-0000000000aa"),
                                instrument(), CoreSide::kBuy,
                                ShareQuantity(kRestingBuyQuantityShares),
                                FixedPrice(kFixtureLimitPriceUnits),
                                CoreOrderType::kLimit, CoreTimeInForce::kRod);
}

CoreCommand ioc_sell(std::string_view command_id, std::string_view order_id) {
  return CoreCommand::new_order(context(), uuid(command_id), uuid(order_id),
                                uuid("0198a001-0000-7000-8000-0000000000aa"),
                                instrument(), CoreSide::kSell,
                                ShareQuantity(kIocSellQuantityShares),
                                FixedPrice(kFixtureLimitPriceUnits),
                                CoreOrderType::kLimit, CoreTimeInForce::kIoc);
}

std::unique_ptr<DeterministicMatchingCore> core() {
  return std::make_unique<DeterministicMatchingCore>(
      std::vector<CoreInstrument>{instrument()}, 1, 0);
}

std::shared_ptr<LeaseFencedPartitionOwnershipPermit> ready_permit() {
  auto permit = std::make_shared<LeaseFencedPartitionOwnershipPermit>(
      PartitionOwnershipIdentity{.partition_id = 0,
                                 .holder_identity = "matching-0:pod-uid-123",
                                 .trading_session_id = "2026-08-11-regular"},
      std::chrono::seconds(kFixtureLeaseFenceSeconds));
  EXPECT_TRUE(permit->confirm_renewal(
      PartitionOwnershipIdentity{0, "matching-0:pod-uid-123", "2026-08-11-regular"},
      std::chrono::steady_clock::time_point{}));
  return permit;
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

// Holds a public ownership check while another thread reports terminal
// failure. The caller releases this gate even if the assertion fails.
class BlockingStartupOwnershipPermit final : public PartitionOwnershipPermit {
 public:
  explicit BlockingStartupOwnershipPermit(
      std::thread::id blocked_thread = std::thread::id{})
      : blocked_thread_(blocked_thread) {}

  [[nodiscard]] std::int32_t partition_id() const override { return 0; }

  [[nodiscard]] bool allows_processing() const override {
    if (block_check_.load(std::memory_order_acquire) &&
        (blocked_thread_ == std::thread::id{} ||
         blocked_thread_ == std::this_thread::get_id())) {
      check_entered_.release();
      return release_check_.try_acquire_for(std::chrono::seconds(kBlockedCallbackReleaseTimeoutSeconds));
    }
    return true;
  }

  [[nodiscard]] PartitionOwnershipStatus status() const override {
    return {.state = PartitionOwnershipState::kPermitted, .reason = {}};
  }

  void block_next_check() noexcept {
    block_check_.store(true, std::memory_order_release);
  }

  [[nodiscard]] bool wait_for_check() {
    return check_entered_.try_acquire_for(std::chrono::seconds(kHandshakeTimeoutSeconds));
  }

  void release_check() noexcept {
    block_check_.store(false, std::memory_order_release);
    release_check_.release();
  }

 private:
  const std::thread::id blocked_thread_;
  std::atomic<bool> block_check_;
  mutable std::binary_semaphore check_entered_{0};
  mutable std::binary_semaphore release_check_{0};
};

// Models a Lease self-fence after the Driver's ownership snapshot but before
// the Supervisor's external-effect admission is serialized.
class SnapshotBeforeFencePermit final : public PartitionOwnershipPermit {
 public:
  SnapshotBeforeFencePermit() : driver_thread_(std::this_thread::get_id()) {}

  [[nodiscard]] std::int32_t partition_id() const override { return 0; }

  [[nodiscard]] bool allows_processing() const override {
    if (std::this_thread::get_id() != driver_thread_) {
      // The writer has not observed this revocation yet.
      return true;
    }
    const bool permitted = !fenced_.load(std::memory_order_acquire);
    if (pause_snapshot_.load(std::memory_order_acquire)) {
      snapshot_entered_.release();
      if (!release_snapshot_.try_acquire_for(std::chrono::seconds(kBlockedCallbackReleaseTimeoutSeconds))) {
        return false;
      }
    }
    return permitted;
  }

  [[nodiscard]] PartitionOwnershipStatus status() const override {
    return {.state = fenced_.load(std::memory_order_acquire)
                         ? PartitionOwnershipState::kSelfFenced
                         : PartitionOwnershipState::kPermitted,
            .reason = {}};
  }

  [[nodiscard]] std::optional<ExternalAdmission> try_begin_external_admission()
      const override {
    if (std::this_thread::get_id() == driver_thread_ &&
        pause_snapshot_.load(std::memory_order_acquire)) {
      snapshot_entered_.release();
      if (!release_snapshot_.try_acquire_for(std::chrono::seconds(kBlockedCallbackReleaseTimeoutSeconds))) {
        return std::nullopt;
      }
    }
    std::unique_lock lock(fence_mutex_);
    if (fenced_.load(std::memory_order_acquire)) {
      return std::nullopt;
    }
    return ExternalAdmission(std::move(lock));
  }

  void pause_next_snapshot() noexcept {
    pause_snapshot_.store(true, std::memory_order_release);
  }

  [[nodiscard]] bool wait_for_snapshot() {
    return snapshot_entered_.try_acquire_for(std::chrono::seconds(kHandshakeTimeoutSeconds));
  }

  void fence_and_release() noexcept {
    {
      const std::scoped_lock lock(fence_mutex_);
      fenced_.store(true, std::memory_order_release);
      pause_snapshot_.store(false, std::memory_order_release);
    }
    release_snapshot_.release();
  }

 private:
  const std::thread::id driver_thread_;
  mutable std::mutex fence_mutex_;
  std::atomic<bool> fenced_;
  std::atomic<bool> pause_snapshot_;
  mutable std::binary_semaphore snapshot_entered_{0};
  mutable std::binary_semaphore release_snapshot_{0};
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

// Models a revoked Lease observed by the Driver before the writer thread
// performs its next periodic ownership check.
class DriverObservedFencePermit final : public PartitionOwnershipPermit {
 public:
  DriverObservedFencePermit() : driver_thread_(std::this_thread::get_id()) {}

  [[nodiscard]] std::int32_t partition_id() const override { return 0; }

  [[nodiscard]] bool allows_processing() const override {
    return std::this_thread::get_id() != driver_thread_ ||
           !fenced_.load(std::memory_order_acquire);
  }

  [[nodiscard]] PartitionOwnershipStatus status() const override {
    return {.state = fenced_.load(std::memory_order_acquire)
                         ? PartitionOwnershipState::kSelfFenced
                         : PartitionOwnershipState::kPermitted,
            .reason = {}};
  }

  void fence() noexcept { fenced_.store(true, std::memory_order_release); }

 private:
  const std::thread::id driver_thread_;
  std::atomic<bool> fenced_;
};

// Holds the writer before process_one() and the submitter immediately before
// attempting to enqueue into a full ring, allowing a deterministic state race.
class InterleavedOwnershipPermit final : public PartitionOwnershipPermit {
 public:
  InterleavedOwnershipPermit() : owner_thread_(std::this_thread::get_id()) {}

  [[nodiscard]] std::int32_t partition_id() const override { return 0; }

  [[nodiscard]] bool allows_processing() const override {
    std::unique_lock lock(mutex_);
    const auto caller = std::this_thread::get_id();
    if (caller == owner_thread_) {
      return true;
    }
    if (caller == submitter_thread_) {
      if (++submitter_checks_ == kSecondSubmitterCheck) {
        submitter_blocked_ = true;
        condition_.notify_all();
        return condition_.wait_for(lock, std::chrono::seconds(kInterleavingWaitTimeoutSeconds),
                                   [this] { return release_submitter_; });
      }
      return true;
    }
    writer_blocked_ = true;
    condition_.notify_all();
    condition_.wait_for(lock, std::chrono::seconds(kInterleavingReleaseTimeoutSeconds),
                        [this] { return release_writer_; });
    return false;
  }

  [[nodiscard]] PartitionOwnershipStatus status() const override {
    return {.state = PartitionOwnershipState::kPermitted, .reason = {}};
  }

  void mark_submitter() {
    const std::scoped_lock lock(mutex_);
    submitter_thread_ = std::this_thread::get_id();
  }

  [[nodiscard]] bool wait_for_writer() const {
    std::unique_lock lock(mutex_);
    return condition_.wait_for(lock, std::chrono::seconds(kInterleavingWaitTimeoutSeconds),
                               [this] { return writer_blocked_; });
  }

  [[nodiscard]] bool wait_for_submitter() const {
    std::unique_lock lock(mutex_);
    return condition_.wait_for(lock, std::chrono::seconds(kInterleavingWaitTimeoutSeconds),
                               [this] { return submitter_blocked_; });
  }

  void release_submitter() {
    const std::scoped_lock lock(mutex_);
    release_submitter_ = true;
    condition_.notify_all();
  }

  void release_writer() {
    const std::scoped_lock lock(mutex_);
    release_writer_ = true;
    condition_.notify_all();
  }

 private:
  const std::thread::id owner_thread_;
  mutable std::mutex mutex_;
  mutable std::condition_variable condition_;
  std::thread::id submitter_thread_;
  mutable int submitter_checks_{};
  mutable bool writer_blocked_{};
  mutable bool submitter_blocked_{};
  bool release_submitter_{};
  bool release_writer_{};
};

bool wait_for_output(MatchingRuntimeSupervisor &supervisor, std::size_t count) {
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (std::chrono::steady_clock::now() < deadline) {
    if (supervisor.output_size() >= count) {
      return true;
    }
    std::this_thread::yield();
  }
  return supervisor.output_size() >= count;
}

RuntimeSupervisorOptions sanitizer_tolerant_supervisor_options() {
  RuntimeSupervisorOptions options;
  options.startup_timeout = std::chrono::seconds(kSupervisorStartupTimeoutSeconds);
  options.output_drain_timeout = std::chrono::seconds(kSupervisorDrainTimeoutSeconds);
  return options;
}

#ifdef __linux__
TEST(RequestedCpuAffinityTest,
     RejectsCpuIdsBeyondNativeAffinitySetBeforeExpandingRange) {
  const std::string maximum = std::to_string(CPU_SETSIZE - 1);
  const std::string unsupported = std::to_string(CPU_SETSIZE);
  EXPECT_NO_THROW((RequestedCpuAffinity("0-" + maximum)));
  EXPECT_THROW((RequestedCpuAffinity("0-" + unsupported)),
               std::invalid_argument);
  EXPECT_THROW((RequestedCpuAffinity(unsupported)), std::invalid_argument);
  EXPECT_THROW((RequestedCpuAffinity("0-2147483647")), std::invalid_argument);
}
#endif

TEST(MatchingRuntimeSupervisorTest, KeepsWriterParkedUntilStartupGateIsReleased) {
  const auto permit = ready_permit();
  auto affinity = std::make_unique<AlwaysPinnedAffinity>();
  MatchingRuntime runtime(core(), kTwoSlotInputCapacity, kFixtureOutputCapacity, permit);
  MatchingRuntimeSupervisor supervisor(
      runtime, permit, std::move(affinity), sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(supervisor.start());
  EXPECT_EQ(supervisor.state(), MatchingRuntimeSupervisorState::kParked);
  EXPECT_FALSE(supervisor.submit(order(
      "0198a001-0000-7000-8000-000000000020",
      "0198a001-0000-7000-8000-000000000030")));

  ASSERT_TRUE(supervisor.release_startup());
  ASSERT_TRUE(supervisor.submit(order(
      "0198a001-0000-7000-8000-000000000021",
      "0198a001-0000-7000-8000-000000000031")));
  ASSERT_TRUE(wait_for_output(supervisor, 2))
      << "state=" << static_cast<int>(supervisor.state())
      << ", failure=" << supervisor.failure_reason()
      << ", input_size=" << runtime.input_size()
      << ", output_size=" << runtime.output_size();
  supervisor.shutdown(std::chrono::seconds(kLongShutdownTimeoutSeconds));
  EXPECT_EQ(supervisor.state(), MatchingRuntimeSupervisorState::kStopped);
}

TEST(MatchingRuntimeSupervisorTest,
     ShutdownWithHealthyOwnershipObserverStopsWithoutFabricatedFailure) {
  const auto ownership = ready_permit();
  MatchingRuntime runtime(core(), kTwoSlotInputCapacity, kFixtureOutputCapacity, ownership);
  auto options = sanitizer_tolerant_supervisor_options();
  options.ownership_poll_interval = std::chrono::milliseconds(1);
  options.ownership_observer = [] { return true; };
  MatchingRuntimeSupervisor supervisor(runtime, ownership,
                                       std::make_unique<AlwaysPinnedAffinity>(),
                                       std::move(options));
  ASSERT_TRUE(supervisor.start());
  ASSERT_TRUE(supervisor.release_startup());

  supervisor.shutdown(std::chrono::seconds(kShutdownTimeoutSeconds));
  EXPECT_EQ(supervisor.state(), MatchingRuntimeSupervisorState::kStopped);
  EXPECT_TRUE(supervisor.failure_reason().empty());
}

TEST(MatchingRuntimeSupervisorTest, ConvertsWriterPinFailureIntoTerminalFailure) {
  const auto permit = ready_permit();
  MatchingRuntime runtime(core(), kTwoSlotInputCapacity, kFixtureOutputCapacity, permit);
  MatchingRuntimeSupervisor supervisor(
      runtime,
      permit,
      std::make_unique<RefusingAffinity>(),
      RuntimeSupervisorOptions{});

  EXPECT_FALSE(supervisor.start());
  EXPECT_EQ(supervisor.state(), MatchingRuntimeSupervisorState::kFailedClosed);
  EXPECT_EQ(supervisor.failure_reason(), "MATCHING_WRITER_CPU_AFFINITY_FAILED");
}

TEST(MatchingRuntimeSupervisorTest, TerminalAlertStopsTheWriterWithoutUsingADataRing) {
  const auto permit = ready_permit();
  MatchingRuntime runtime(core(), kTwoSlotInputCapacity, kFixtureOutputCapacity, permit);
  MatchingRuntimeSupervisor supervisor(
      runtime,
      permit,
      std::make_unique<AlwaysPinnedAffinity>(),
      RuntimeSupervisorOptions{});

  ASSERT_TRUE(supervisor.start());
  ASSERT_TRUE(supervisor.release_startup());
  supervisor.fail_closed("TEST_TERMINAL_ALERT");
  ASSERT_TRUE(supervisor.wait_until_stopped(std::chrono::seconds(2)));

  EXPECT_EQ(supervisor.state(), MatchingRuntimeSupervisorState::kFailedClosed);
  EXPECT_EQ(supervisor.failure_reason(), "TEST_TERMINAL_ALERT");
}

TEST(MatchingRuntimeSupervisorTest,
     StartupOwnershipCheckMustNotBlockConcurrentFailClosed) {
  const auto ownership = std::make_shared<BlockingStartupOwnershipPermit>();
  MatchingRuntime runtime(core(), kTwoSlotInputCapacity, kFixtureOutputCapacity, ownership);
  MatchingRuntimeSupervisor supervisor(runtime, ownership,
                                       std::make_unique<AlwaysPinnedAffinity>(),
                                       sanitizer_tolerant_supervisor_options());
  ASSERT_TRUE(supervisor.start());
  ownership->block_next_check();

  bool startup_released = false;
  std::jthread startup_thread(
      [&] { startup_released = supervisor.release_startup(); });
  const bool check_entered = ownership->wait_for_check();
  if (!check_entered) {
    ownership->release_check();
    startup_thread.join();
    FAIL() << "release_startup did not reach the ownership check";
    return;
  }

  std::binary_semaphore failure_started{0};
  std::binary_semaphore failure_completed{0};
  std::jthread failure_thread([&] {
    failure_started.release();
    supervisor.fail_closed("MATCHING_TEST_FAILURE_DURING_STARTUP_CHECK");
    failure_completed.release();
  });
  const bool failure_started_in_time =
      failure_started.try_acquire_for(std::chrono::seconds(2));
  const bool failure_completed_before_adapter_release =
      failure_completed.try_acquire_for(std::chrono::seconds(2));

  ownership->release_check();
  startup_thread.join();
  failure_thread.join();
  EXPECT_TRUE(failure_started_in_time);
  EXPECT_TRUE(failure_completed_before_adapter_release);
  EXPECT_FALSE(startup_released);
  EXPECT_EQ(supervisor.state(), MatchingRuntimeSupervisorState::kFailedClosed);
  EXPECT_EQ(supervisor.failure_reason(),
            "MATCHING_TEST_FAILURE_DURING_STARTUP_CHECK");
}

TEST(MatchingRuntimeSupervisorTest,
     ShutdownCancelsBlockedStartupGateWithoutFabricatingFailure) {
  const auto ownership = std::make_shared<BlockingStartupOwnershipPermit>(
      std::this_thread::get_id());
  MatchingRuntime runtime(core(), kTwoSlotInputCapacity, kFixtureOutputCapacity, ownership);
  std::binary_semaphore observer_entered{0};
  std::binary_semaphore allow_observer{0};
  auto options = sanitizer_tolerant_supervisor_options();
  options.ownership_observer = [&] {
    observer_entered.release();
    return allow_observer.try_acquire_for(std::chrono::seconds(kThreadReleaseTimeoutSeconds));
  };
  MatchingRuntimeSupervisor supervisor(runtime, ownership,
                                       std::make_unique<AlwaysPinnedAffinity>(),
                                       std::move(options));
  ASSERT_TRUE(supervisor.start());
  ASSERT_TRUE(observer_entered.try_acquire_for(std::chrono::seconds(2)));
  ownership->block_next_check();

  std::binary_semaphore release_returned{0};
  bool check_entered = false;
  bool quiescing_before_release = false;
  bool startup_gate_returned = false;
  std::jthread canceller([&] {
    check_entered = ownership->wait_for_check();
    if (check_entered) {
      std::jthread stopper(
          [&] { supervisor.shutdown(std::chrono::seconds(kExtendedShutdownTimeoutSeconds)); });
      const auto deadline =
          std::chrono::steady_clock::now() + std::chrono::seconds(2);
      while (supervisor.state() != MatchingRuntimeSupervisorState::kQuiescing &&
             std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
      }
      quiescing_before_release =
          supervisor.state() == MatchingRuntimeSupervisorState::kQuiescing;
      ownership->release_check();
      startup_gate_returned =
          release_returned.try_acquire_for(std::chrono::seconds(kHandshakeTimeoutSeconds));
      allow_observer.release();
      stopper.join();
    } else {
      ownership->release_check();
      allow_observer.release();
    }
  });

  const bool accepted = supervisor.release_startup();
  const auto state_after_gate = supervisor.state();
  const auto reason_after_gate = supervisor.failure_reason();
  release_returned.release();
  canceller.join();

  EXPECT_TRUE(check_entered);
  EXPECT_TRUE(quiescing_before_release);
  EXPECT_TRUE(startup_gate_returned);
  EXPECT_FALSE(accepted);
  EXPECT_EQ(state_after_gate, MatchingRuntimeSupervisorState::kQuiescing);
  EXPECT_TRUE(reason_after_gate.empty());
  EXPECT_EQ(supervisor.state(), MatchingRuntimeSupervisorState::kStopped);
}

TEST(MatchingRuntimeSupervisorTest,
     ConcurrentLifecycleCallersCannotRaceStartupAndShutdown) {
  constexpr auto kConcurrentLifecycleAttempts = 8;
  for (int attempt = 0; attempt < kConcurrentLifecycleAttempts; ++attempt) {
    const auto ownership = ready_permit();
    MatchingRuntime runtime(core(), kTwoSlotInputCapacity, kFixtureOutputCapacity, ownership);
    MatchingRuntimeSupervisor supervisor(
        runtime, ownership, std::make_unique<AlwaysPinnedAffinity>(),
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
  const auto ownership = ready_permit();
  MatchingRuntime runtime(core(), kTwoSlotInputCapacity, kFixtureOutputCapacity, ownership);
  std::binary_semaphore pin_entered{0};
  std::binary_semaphore allow_pin{0};
  std::binary_semaphore observer_entered{0};
  std::binary_semaphore allow_observer{0};
  std::atomic<bool> first_observer_call{true};
  auto options = sanitizer_tolerant_supervisor_options();
  options.ownership_observer = [&] {
    if (first_observer_call.exchange(false, std::memory_order_acq_rel)) {
      observer_entered.release();
    }
    return allow_observer.try_acquire_for(std::chrono::seconds(kThreadReleaseTimeoutSeconds));
  };
  MatchingRuntimeSupervisor supervisor(
      runtime, ownership,
      std::make_unique<BlockingStartupAffinity>(pin_entered, allow_pin),
      std::move(options));

  bool started = true;
  std::jthread starter([&] { started = supervisor.start(); });
  const bool writer_pinning =
      pin_entered.try_acquire_for(std::chrono::seconds(2));
  const bool observer_running =
      observer_entered.try_acquire_for(std::chrono::seconds(2));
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
  allow_observer.release();
  stopper.join();

  EXPECT_TRUE(writer_pinning);
  EXPECT_TRUE(observer_running);
  EXPECT_TRUE(shutdown_started);
  EXPECT_FALSE(started);
  EXPECT_EQ(state_after_cancel, MatchingRuntimeSupervisorState::kQuiescing);
  EXPECT_TRUE(reason_after_cancel.empty());
  EXPECT_EQ(supervisor.state(), MatchingRuntimeSupervisorState::kStopped);
}

TEST(MatchingRuntimeSupervisorTest,
     ConcurrentWaitersCannotJoinTheSameWriterOrObserverTwice) {
  const auto ownership = ready_permit();
  MatchingRuntime runtime(core(), kTwoSlotInputCapacity, kFixtureOutputCapacity, ownership);
  std::binary_semaphore observer_entered{0};
  std::binary_semaphore release_observer{0};
  std::binary_semaphore writer_exited{0};
  auto options = sanitizer_tolerant_supervisor_options();
  options.ownership_observer = [&]() -> bool {
    observer_entered.release();
    return release_observer.try_acquire_for(std::chrono::seconds(kThreadReleaseTimeoutSeconds));
  };
  MatchingRuntimeSupervisor supervisor(
      runtime, ownership,
      std::make_unique<ExitNotifyingAffinity>(writer_exited),
      std::move(options));
  ASSERT_TRUE(supervisor.start());
  ASSERT_TRUE(supervisor.release_startup());
  ASSERT_TRUE(observer_entered.try_acquire_for(std::chrono::seconds(2)));
  supervisor.fail_closed("MATCHING_TEST_CONCURRENT_JOIN");
  const bool writer_stopped =
      writer_exited.try_acquire_for(std::chrono::seconds(5));

  std::barrier launch{kLaunchBarrierParticipants};
  std::counting_semaphore<2> calling_wait{0};
  std::counting_semaphore<2> returned{0};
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
    returned.release();
  };
  std::jthread first([&] { wait(results.front()); });
  std::jthread second([&] { wait(results.back()); });
  launch.arrive_and_wait();
  const bool first_calling = calling_wait.try_acquire_for(std::chrono::seconds(kHandshakeTimeoutSeconds));
  const bool second_calling = calling_wait.try_acquire_for(std::chrono::seconds(kHandshakeTimeoutSeconds));
  // The public interface cannot prove entry into the internal join. Keep the
  // observer blocked until both contenders have approached wait and neither
  // has returned during the bounded observation window.
  constexpr auto kConcurrentWaitObservation = std::chrono::milliseconds(100);
  const bool returned_early = returned.try_acquire_for(kConcurrentWaitObservation);
  release_observer.release();
  first.join();
  second.join();

  EXPECT_TRUE(writer_stopped);
  EXPECT_TRUE(first_calling && second_calling);
  EXPECT_FALSE(returned_early);
  for (const auto& result : results) {
    EXPECT_EQ(result.failure, nullptr);
    EXPECT_TRUE(result.stopped);
  }
  EXPECT_EQ(supervisor.state(), MatchingRuntimeSupervisorState::kFailedClosed);
  EXPECT_EQ(supervisor.failure_reason(), "MATCHING_TEST_CONCURRENT_JOIN");
}

TEST(MatchingRuntimeSupervisorTest,
     WaitUntilStoppedMustRespectTimeoutWithObserverStillInFlight) {
  const auto ownership = ready_permit();
  MatchingRuntime runtime(core(), kTwoSlotInputCapacity, kFixtureOutputCapacity, ownership);
  std::binary_semaphore observer_entered{0};
  std::binary_semaphore release_observer{0};
  std::binary_semaphore writer_exited{0};
  auto options = sanitizer_tolerant_supervisor_options();
  options.ownership_observer = [&]() -> bool {
    observer_entered.release();
    return release_observer.try_acquire_for(std::chrono::seconds(kThreadReleaseTimeoutSeconds));
  };
  MatchingRuntimeSupervisor supervisor(
      runtime, ownership,
      std::make_unique<ExitNotifyingAffinity>(writer_exited),
      std::move(options));
  ASSERT_TRUE(supervisor.start());
  ASSERT_TRUE(supervisor.release_startup());
  ASSERT_TRUE(observer_entered.try_acquire_for(std::chrono::seconds(2)));
  supervisor.fail_closed("MATCHING_TEST_OBSERVER_STILL_IN_FLIGHT");
  const bool writer_stopped =
      writer_exited.try_acquire_for(std::chrono::seconds(5));

  std::binary_semaphore waiter_started{0};
  std::binary_semaphore waiter_returned{0};
  bool stopped = true;
  std::jthread waiter([&] {
    waiter_started.release();
    stopped = supervisor.wait_until_stopped(std::chrono::milliseconds(kIncompleteStopTimeoutMillis));
    waiter_returned.release();
  });
  const bool started = waiter_started.try_acquire_for(std::chrono::seconds(2));
  const bool returned_before_observer_release =
      waiter_returned.try_acquire_for(std::chrono::milliseconds(500));
  release_observer.release();
  waiter.join();

  EXPECT_TRUE(writer_stopped);
  EXPECT_TRUE(started);
  EXPECT_TRUE(returned_before_observer_release);
  EXPECT_FALSE(stopped);
  EXPECT_EQ(supervisor.state(), MatchingRuntimeSupervisorState::kFailedClosed);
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

  const auto ownership = ready_permit();
  MatchingRuntime runtime(core(), kTwoSlotInputCapacity, kFixtureOutputCapacity, ownership);
  MatchingRuntimeSupervisor supervisor(runtime, ownership,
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
     BackgroundOwnershipObserverCannotAdmitEffectsAfterFailure) {
  const auto ownership = ready_permit();
  MatchingRuntime runtime(core(), kTwoSlotInputCapacity, kFixtureOutputCapacity, ownership);
  std::binary_semaphore release_observer{0};
  auto options = sanitizer_tolerant_supervisor_options();
  options.ownership_observer = [&release_observer]() -> bool {
    if (release_observer.try_acquire_for(std::chrono::seconds(kShortObserverReleaseTimeoutSeconds))) {
      throw std::runtime_error(
          "simulated asynchronous ownership observer failure");
    }
    return true;
  };
  MatchingRuntimeSupervisor supervisor(runtime, ownership,
                                       std::make_unique<AlwaysPinnedAffinity>(),
                                       std::move(options));

  ASSERT_TRUE(supervisor.start());
  ASSERT_TRUE(supervisor.release_startup());
  auto effect = supervisor.try_begin_external_effect();
  ASSERT_TRUE(effect.has_value());

  release_observer.release();
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (supervisor.state() != MatchingRuntimeSupervisorState::kFailing &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::yield();
  }
  EXPECT_EQ(supervisor.state(), MatchingRuntimeSupervisorState::kFailing);
  EXPECT_FALSE(supervisor.try_begin_external_effect().has_value());
  EXPECT_EQ(supervisor.failure_reason(),
            "MATCHING_OWNERSHIP_OBSERVER_EXCEPTION:simulated asynchronous "
            "ownership observer failure");

  effect.reset();
  EXPECT_EQ(supervisor.state(), MatchingRuntimeSupervisorState::kFailedClosed);
  EXPECT_TRUE(supervisor.wait_until_stopped(std::chrono::seconds(10)));
}

TEST(MatchingRuntimeSupervisorTest,
     ExternalEffectAdmissionRejectsOwnershipRevokedBeforeObserverFailure) {
  const auto ownership = std::make_shared<DriverObservedFencePermit>();
  MatchingRuntime runtime(core(), kTwoSlotInputCapacity, kFixtureOutputCapacity, ownership);
  MatchingRuntimeSupervisor supervisor(runtime, ownership,
                                       std::make_unique<AlwaysPinnedAffinity>(),
                                       sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(supervisor.start());
  ASSERT_TRUE(supervisor.release_startup());
  ASSERT_TRUE(supervisor.try_begin_external_effect().has_value());

  ownership->fence();
  EXPECT_FALSE(supervisor.try_begin_external_effect().has_value());
  EXPECT_EQ(supervisor.state(), MatchingRuntimeSupervisorState::kFailedClosed);
  EXPECT_EQ(supervisor.failure_reason(), "MATCHING_OWNERSHIP_LOST");
}

TEST(MatchingRuntimeSupervisorTest,
     ExternalEffectCannotAdmitAStaleOwnershipSnapshotAfterSelfFence) {
  const auto ownership = std::make_shared<SnapshotBeforeFencePermit>();
  MatchingRuntime runtime(core(), kTwoSlotInputCapacity, kFixtureOutputCapacity, ownership);
  MatchingRuntimeSupervisor supervisor(runtime, ownership,
                                       std::make_unique<AlwaysPinnedAffinity>(),
                                       sanitizer_tolerant_supervisor_options());
  ASSERT_TRUE(supervisor.start());
  ASSERT_TRUE(supervisor.release_startup());
  ownership->pause_next_snapshot();

  bool snapshot_observed = false;
  std::jthread fencer([&] {
    snapshot_observed = ownership->wait_for_snapshot();
    ownership->fence_and_release();
  });
  auto effect = supervisor.try_begin_external_effect();
  fencer.join();

  EXPECT_TRUE(snapshot_observed);
  EXPECT_FALSE(effect.has_value());
  EXPECT_EQ(supervisor.state(), MatchingRuntimeSupervisorState::kFailedClosed);
  EXPECT_EQ(supervisor.failure_reason(), "MATCHING_OWNERSHIP_LOST");
}

TEST(MatchingRuntimeSupervisorTest,
     ShutdownDoesNotReportStoppedWithExternalEffectStillInFlight) {
  const auto ownership = ready_permit();
  MatchingRuntime runtime(core(), kTwoSlotInputCapacity, kFixtureOutputCapacity, ownership);
  MatchingRuntimeSupervisor supervisor(runtime, ownership,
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

TEST(MatchingRuntimeSupervisorTest,
     ShutdownMustNotMaskFailureFromAnInFlightOwnershipObserver) {
  const auto ownership = ready_permit();
  MatchingRuntime runtime(core(), kTwoSlotInputCapacity, kFixtureOutputCapacity, ownership);
  std::binary_semaphore observer_entered{0};
  std::binary_semaphore release_observer{0};
  std::binary_semaphore writer_exited{0};
  auto options = sanitizer_tolerant_supervisor_options();
  options.ownership_observer = [&]() -> bool {
    observer_entered.release();
    if (release_observer.try_acquire_for(std::chrono::seconds(kThreadReleaseTimeoutSeconds))) {
      throw std::runtime_error("observer failure during shutdown");
    }
    return true;
  };
  MatchingRuntimeSupervisor supervisor(
      runtime, ownership,
      std::make_unique<ExitNotifyingAffinity>(writer_exited),
      std::move(options));
  ASSERT_TRUE(supervisor.start());
  ASSERT_TRUE(supervisor.release_startup());
  ASSERT_TRUE(observer_entered.try_acquire_for(std::chrono::seconds(2)));
  auto effect = supervisor.try_begin_external_effect();
  ASSERT_TRUE(effect.has_value());

  std::jthread shutdown_thread(
      [&] { supervisor.shutdown(std::chrono::seconds(kLongShutdownTimeoutSeconds)); });
  // The writer's thread-local destructor runs after mark_writer_stopped().
  // The observer remains blocked until the last effect has been released.
  const bool writer_stopped =
      writer_exited.try_acquire_for(std::chrono::seconds(5));
  const auto before_release = supervisor.state();
  effect.reset();
  const auto after_release = supervisor.state();
  release_observer.release();
  shutdown_thread.join();

  EXPECT_TRUE(writer_stopped);
  EXPECT_EQ(before_release, MatchingRuntimeSupervisorState::kQuiescing);
  EXPECT_EQ(after_release, MatchingRuntimeSupervisorState::kQuiescing);
  EXPECT_EQ(supervisor.state(), MatchingRuntimeSupervisorState::kFailedClosed);
  EXPECT_EQ(supervisor.failure_reason(),
            "MATCHING_OWNERSHIP_OBSERVER_EXCEPTION:"
            "observer failure during shutdown");
}

TEST(MatchingRuntimeSupervisorTest,
     ConcurrentBackpressureCannotReplaceTerminalFailure) {
  auto permit = std::make_shared<InterleavedOwnershipPermit>();
  MatchingRuntime runtime(core(), 1, kFixtureOutputCapacity, permit);
  ASSERT_TRUE(runtime.submit(order("0198a001-0000-7000-8000-000000000070",
                                   "0198a001-0000-7000-8000-000000000080")));
  MatchingRuntimeSupervisor supervisor(runtime, permit,
                                       std::make_unique<AlwaysPinnedAffinity>(),
                                       sanitizer_tolerant_supervisor_options());
  ASSERT_TRUE(supervisor.start());
  ASSERT_TRUE(supervisor.release_startup());
  const bool writer_blocked = permit->wait_for_writer();
  if (!writer_blocked) {
    supervisor.fail_closed("TEST_UNEXPECTED_WRITER_STATE");
    permit->release_writer();
    EXPECT_TRUE(writer_blocked);
    EXPECT_TRUE(supervisor.wait_until_stopped(std::chrono::seconds(3)));
    return;
  }

  bool accepted = false;
  std::jthread submitter([&] {
    permit->mark_submitter();
    accepted = supervisor
                   .submit(order("0198a001-0000-7000-8000-000000000071",
                                 "0198a001-0000-7000-8000-000000000081"))
                   .has_value();
  });
  const bool submitter_blocked = permit->wait_for_submitter();
  supervisor.fail_closed("TEST_TERMINAL_WHILE_SUBMITTING");
  permit->release_submitter();
  submitter.join();
  EXPECT_TRUE(submitter_blocked);
  EXPECT_FALSE(accepted);
  EXPECT_EQ(supervisor.state(), MatchingRuntimeSupervisorState::kFailedClosed);

  permit->release_writer();
  ASSERT_TRUE(supervisor.wait_until_stopped(std::chrono::seconds(3)));
  EXPECT_EQ(supervisor.state(), MatchingRuntimeSupervisorState::kFailedClosed);
  EXPECT_EQ(supervisor.failure_reason(), "TEST_TERMINAL_WHILE_SUBMITTING");
}

TEST(MatchingRuntimeTest, BoundedInputRingNeverOverwritesAnUnreadCommand) {
  const auto permit = ready_permit();
  MatchingRuntime runtime(core(), 1, kFixtureOutputCapacity, permit);

  const auto first = order(
      "0198a001-0000-7000-8000-000000000001",
      "0198a001-0000-7000-8000-000000000011");
  EXPECT_TRUE(runtime.submit(first));
  EXPECT_FALSE(runtime.submit(order(
      "0198a001-0000-7000-8000-000000000002",
      "0198a001-0000-7000-8000-000000000012")));
  EXPECT_EQ(runtime.input_size(), 1U);
  EXPECT_EQ(runtime.process_one(), MatchingRuntimeStep::kProcessed);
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
  const auto permit = ready_permit();
  MatchingRuntime runtime(core(), 1, kFixtureOutputCapacity, permit);

  ASSERT_TRUE(runtime.submit(order(
      "0198a001-0000-7000-8000-000000000007",
      "0198a001-0000-7000-8000-000000000017")));
  EXPECT_FALSE(runtime.submit(order(
      "0198a001-0000-7000-8000-000000000008",
      "0198a001-0000-7000-8000-000000000018")));

  ASSERT_EQ(runtime.process_one(), MatchingRuntimeStep::kProcessed);
  ASSERT_TRUE(runtime.take_output().has_value());
  ASSERT_TRUE(runtime.take_output().has_value());

  const auto sequence = runtime.submit(order(
      "0198a001-0000-7000-8000-000000000009",
      "0198a001-0000-7000-8000-000000000019"));
  ASSERT_TRUE(sequence.has_value());
  EXPECT_EQ(test_support::checked_optional(sequence), 1U);
}

TEST(MatchingRuntimeTest, FramesConsecutiveInputsAndAMultiEventBurst) {
  const auto permit = ready_permit();
  MatchingRuntime runtime(core(), kTwoSlotInputCapacity, kFixtureOutputCapacity, permit);
  ASSERT_TRUE(runtime.submit(order(
      "0198a001-0000-7000-8000-000000000005",
      "0198a001-0000-7000-8000-000000000015")));
  ASSERT_EQ(runtime.process_one(), MatchingRuntimeStep::kProcessed);
  ASSERT_TRUE(runtime.take_output().has_value());
  const auto first_end = runtime.take_output();
  ASSERT_TRUE(first_end.has_value());
  EXPECT_EQ(std::get<RuntimeEndOfInput>(test_support::checked_optional(first_end)).input_sequence, 0U);

  ASSERT_TRUE(runtime.submit(ioc_sell(
      "0198a001-0000-7000-8000-000000000006",
      "0198a001-0000-7000-8000-000000000016")));
  ASSERT_EQ(runtime.process_one(), MatchingRuntimeStep::kProcessed);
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

TEST(MatchingRuntimeTest, RejectsAnOutputRingThatCannotHoldOneWorstCaseFrame) {
  const auto permit = ready_permit();

  EXPECT_THROW(MatchingRuntime(core(), 1, 2, permit), std::invalid_argument);
}

TEST(MatchingRuntimeTest, OutputBackpressureLeavesTheInputCommandUnconsumed) {
  const auto permit = ready_permit();
  MatchingRuntime runtime(core(), 1, kFixtureOutputCapacity, permit);
  ASSERT_TRUE(runtime.submit(order(
      "0198a001-0000-7000-8000-000000000003",
      "0198a001-0000-7000-8000-000000000013")));
  ASSERT_EQ(runtime.process_one(), MatchingRuntimeStep::kProcessed);
  EXPECT_EQ(runtime.output_size(), 2U);

  ASSERT_TRUE(runtime.submit(CoreCommand::open(
      context(), uuid("0198a001-0000-7000-8000-000000000004"), 15)));

  EXPECT_EQ(runtime.process_one(), MatchingRuntimeStep::kOutputBackpressured);
  EXPECT_EQ(runtime.input_size(), 1U);
  ASSERT_TRUE(runtime.take_output().has_value());
  ASSERT_TRUE(runtime.take_output().has_value());

  EXPECT_EQ(runtime.process_one(), MatchingRuntimeStep::kProcessed);
  EXPECT_EQ(runtime.input_size(), 0U);
  const auto end = runtime.take_output();
  ASSERT_TRUE(end.has_value());
  ASSERT_TRUE(std::holds_alternative<RuntimeEndOfInput>(test_support::checked_optional(end)));
  EXPECT_EQ(std::get<RuntimeEndOfInput>(test_support::checked_optional(end)).output_count, 0U);
}

TEST(MatchingRuntimeTest, SelfFencedPermitLeavesQueuedCommandsUnread) {
  const auto permit = ready_permit();
  MatchingRuntime runtime(core(), 1, kFixtureOutputCapacity, permit);
  ASSERT_TRUE(runtime.submit(order(
      "0198a001-0000-7000-8000-000000000004",
      "0198a001-0000-7000-8000-000000000014")));

  EXPECT_FALSE(permit->confirm_renewal(
      PartitionOwnershipIdentity{0, "foreign-pod", "2026-08-11-regular"}, {}));

  EXPECT_EQ(runtime.process_one(), MatchingRuntimeStep::kOwnershipDenied);
  EXPECT_EQ(runtime.input_size(), 1U);
  EXPECT_EQ(runtime.output_size(), 0U);
}

} // namespace
} // namespace simplematch::matching
