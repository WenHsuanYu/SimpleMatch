#include "simplematch/matching/runtime/matching_partition_runtime_driver.hpp"
#include "matching_test_support.hpp"

#include <gtest/gtest.h>
#include <spdlog/sinks/callback_sink.h>
#include <spdlog/spdlog.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <fstream>
#include <functional>
#include <iomanip>
#include <ios>
#include <memory>
#include <optional>
#include <sstream>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

#include "simplematch/v1/common.pb.h"
#include "simplematch/v1/matching.pb.h"
#include "simplematch/matching/core/deterministic_matching_core.hpp"
#include "simplematch/matching/runtime/matching_event_encoder.hpp"
#include "simplematch/matching/runtime/matching_event_publisher.hpp"
#include "simplematch/matching/runtime/matching_runtime_supervisor.hpp"
#include "simplematch/matching/runtime/partition_replay_coordinator.hpp"

namespace simplematch::matching {
namespace {
const std::atomic<bool> kNoShutdownRequested{false};
constexpr auto kCommandsPerAccount = 2;
constexpr auto kOpenAndOrderEndOffset = 2;
constexpr auto kAtomicCrossingOffset = 2;
constexpr auto kAtomicDuplicateOffset = 3;
constexpr auto kAtomicCrossingEndOffset = 4;
constexpr auto kAtomicCrossingQuantityShares = 150;
constexpr auto kAtomicRecoveryEndOffset = 3;
constexpr auto kAtomicRecoveryNextOffset = 2;
constexpr auto kDuplicateOpenOffset = 2;
constexpr auto kDuplicateOpenBuyOffset = 3;
constexpr auto kDuplicateOpenEndOffset = 4;
constexpr auto kDuplicateOpenSellSerial = 20;
constexpr auto kDuplicateOpenBuySerial = 23;
constexpr auto kWriterFailureWaitAttempts = 2000;
constexpr auto kCommandsPerTradePair = 2;
constexpr auto kSeededCrossingQuantityShares = 200;
constexpr auto kMissingCancelCommandSerial = 24;
constexpr auto kMissingOrderSerial = 0xdead;
constexpr auto kMissingAccountSerial = 0x20000a;
constexpr auto kSeededCloseCommandSerial = 25;
constexpr auto kSellCommandIdBase = 2;
constexpr auto kBuyCommandIdBase = 3;
constexpr auto kSeededCrossingCommandIndex = 21;

constexpr std::string_view kArtifactIdentity =
    "2026-08-11:559b20a59b27576d983eb1b45737f9714c9a3b21f44c2bfb119cf0190f12a2e2";
constexpr std::string_view kImageDigest =
    "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
constexpr auto kFixtureMaximumRestingOrdersPerInstrument = 8;
constexpr auto kFixtureMaximumDistinctCommands = 1'000'000;
constexpr auto kFixtureExpectedPartitionCount = 5;
constexpr auto kFixtureQuantityShares = 100;
constexpr auto kFixtureLimitPriceUnits = 1'000'000;
constexpr auto kUuidSerialHexWidth = 12;
constexpr auto kOrderIdSerialBase = 0x100000;
constexpr auto kAccountIdSerialBase = 0x200000;
constexpr int kFixtureSecondOrderCommandIndex = 4;
constexpr int kFixtureInputCapacity = 1'024;
constexpr int kSupervisorStartupTimeoutSeconds = 10;
constexpr int kSupervisorDrainTimeoutSeconds = 10;
constexpr int kShortDrainTimeoutMillis = 50;
constexpr auto kBrokerShutdownTimeout = std::chrono::seconds(5);

DirectKafkaPartitionAssignment assignment() {
  return {.topic = "matching.commands", .partition = 0};
}

PinnedMatchingIdentity identity() {
  return {.artifact_identity = std::string(kArtifactIdentity),
          .trading_session_id = "2026-08-11-regular",
          .routing_algorithm_version = "stable-least-loaded-v1",
          .matching_image_digest = std::string(kImageDigest),
          .command_schema_version = 1,
          .event_schema_version = 1};
}

std::unique_ptr<DeterministicMatchingCore> core() {
  return std::make_unique<DeterministicMatchingCore>(
      std::vector<CoreInstrument>{
          test_support::checked_optional(CoreInstrument::create("XTAI", "2330"))},
      kFixtureMaximumRestingOrdersPerInstrument, 0);
}

PartitionReplayCoordinator coordinator() {
  return {assignment(),
          identity(),

          core(),
          kFixtureInputCapacity,
          kFixtureMaximumDistinctCommands};
}

RuntimeSupervisorOptions sanitizer_tolerant_supervisor_options() {
  RuntimeSupervisorOptions options;
  options.startup_timeout = std::chrono::seconds(kSupervisorStartupTimeoutSeconds);
  options.output_drain_timeout = std::chrono::seconds(kSupervisorDrainTimeoutSeconds);
  return options;
}

simplematch::v1::matching::MatchingCommand base_command(std::string_view command_id) {
  simplematch::v1::matching::MatchingCommand command;
  auto *header = command.mutable_header();
  header->set_command_id(std::string(command_id));
  header->set_trading_session_id("2026-08-11-regular");
  header->set_partition_id(0);
  header->mutable_artifact_identity()->set_trading_day("2026-08-11");
  header->mutable_artifact_identity()->set_content_sha256(
      "559b20a59b27576d983eb1b45737f9714c9a3b21f44c2bfb119cf0190f12a2e2");
  header->set_routing_algorithm_version("stable-least-loaded-v1");
  return command;
}

AssignedCommandRecord open_record(std::int64_t offset) {
  auto command = base_command("0198a001-0000-7000-8000-000000000001");
  command.mutable_open_barrier()->set_expected_partition_count(
      kFixtureExpectedPartitionCount);
  command.mutable_open_barrier()->set_event_schema_version(1);
  command.mutable_open_barrier()->set_matching_image_digest(std::string(kImageDigest));
  return {.assignment = assignment(),
          .offset = offset,
          .key = command.header().command_id(),
          .value = command.SerializeAsString()};
}

AssignedCommandRecord order_record(std::int64_t offset) {
  auto command = base_command("0198a001-0000-7000-8000-000000000002");
  auto *order = command.mutable_new_order();
  order->set_order_id("0198a001-0000-7000-8000-000000000012");
  order->set_account_id("0198a001-0000-7000-8000-0000000000aa");
  order->mutable_instrument()->set_venue_mic("XTAI");
  order->mutable_instrument()->set_symbol("2330");
  order->set_side(simplematch::v1::SIDE_SELL);
  order->set_quantity_shares(kFixtureQuantityShares);
  order->set_limit_price_units(kFixtureLimitPriceUnits);
  order->set_order_type(simplematch::v1::ORDER_TYPE_LIMIT);
  order->set_time_in_force(simplematch::v1::TIME_IN_FORCE_ROD);
  return {.assignment = assignment(),
          .offset = offset,
          .key = command.header().command_id(),
          .value = command.SerializeAsString()};
}

std::string indexed_uuid(std::uint64_t index) {
  std::ostringstream value;
  value << "0198a001-0000-7000-8000-" << std::hex
        << std::setw(kUuidSerialHexWidth) << std::setfill('0') << index;
  return value.str();
}

AssignedCommandRecord matched_order_record(
    std::int64_t offset, std::uint64_t command_index,
    simplematch::v1::Side side,
    std::int64_t quantity = kFixtureQuantityShares,
    simplematch::v1::TimeInForce time_in_force =
        simplematch::v1::TIME_IN_FORCE_ROD) {
  auto command = base_command(indexed_uuid(command_index));
  auto *order = command.mutable_new_order();
  order->set_order_id(indexed_uuid(kOrderIdSerialBase + command_index));
  order->set_account_id(
      indexed_uuid(kAccountIdSerialBase + (command_index / kCommandsPerAccount)));
  order->mutable_instrument()->set_venue_mic("XTAI");
  order->mutable_instrument()->set_symbol("2330");
  order->set_side(side);
  order->set_quantity_shares(quantity);
  order->set_limit_price_units(kFixtureLimitPriceUnits);
  order->set_order_type(simplematch::v1::ORDER_TYPE_LIMIT);
  order->set_time_in_force(time_in_force);
  return {.assignment = assignment(),
          .offset = offset,
          .key = command.header().command_id(),
          .value = command.SerializeAsString()};
}

AssignedCommandRecord unknown_instrument_order_record(std::int64_t offset) {
  auto command = base_command("0198a001-0000-7000-8000-000000000003");
  auto *order = command.mutable_new_order();
  order->set_order_id("0198a001-0000-7000-8000-000000000013");
  order->set_account_id("0198a001-0000-7000-8000-0000000000aa");
  order->mutable_instrument()->set_venue_mic("XTAI");
  order->mutable_instrument()->set_symbol("9999");
  order->set_side(simplematch::v1::SIDE_SELL);
  order->set_quantity_shares(kFixtureQuantityShares);
  order->set_limit_price_units(kFixtureLimitPriceUnits);
  order->set_order_type(simplematch::v1::ORDER_TYPE_LIMIT);
  order->set_time_in_force(simplematch::v1::TIME_IN_FORCE_ROD);
  return {.assignment = assignment(),
          .offset = offset,
          .key = command.header().command_id(),
          .value = command.SerializeAsString()};
}

class RecordingAtomicPublisher final : public AtomicCommandPublisher {
 public:
  RecordingAtomicPublisher() = default;

  void set_runtime_permitted(std::function<bool()> permitted) override {
    runtime_permitted = std::move(permitted);
  }
  void revoke_runtime_permission() noexcept override { runtime_revoked = true; }

  bool initialize(std::chrono::steady_clock::time_point /*deadline*/,
                  const std::atomic<bool>& /*shutdown_requested*/) override {
    ++initializations;
    if (before_initialize) {
      before_initialize();
    }
    return initialize_ok && !runtime_revoked && runtime_permitted && runtime_permitted();
  }

  bool publish_command(std::int64_t offset, std::span<MatchingEventRecord> records,
                       std::chrono::steady_clock::time_point /*deadline*/) override {
    attempted_offsets.push_back(offset);
    if (before_commit) {
      before_commit(records);
    }
    if (!commit_ok || runtime_revoked || !runtime_permitted || !runtime_permitted()) {
      return false;
    }
    committed.emplace_back(records.begin(), records.end());
    if (after_commit) {
      after_commit();
    }
    return true;
  }

  [[nodiscard]] const std::string& failure_reason() const noexcept override { return failure; }

  bool initialize_ok{true};
  bool commit_ok{true};
  int initializations{};
  std::vector<std::int64_t> attempted_offsets;
  std::vector<std::vector<MatchingEventRecord>> committed;
  std::string failure;
  std::function<bool()> runtime_permitted;
  std::function<void()> before_initialize;
  std::function<void(std::span<const MatchingEventRecord>)> before_commit;
  std::function<void()> after_commit;
  bool runtime_revoked{};
};

class RetainedRecoveryConsumer final : public DirectPartitionKafkaConsumer {
public:
 void assign(const DirectKafkaPartitionAssignment& value) override {
   calls_.emplace_back("assign");
   assigned_ = value;
 }

 std::optional<AssignedCommandRecord> poll() override {
   calls_.emplace_back("poll");
   if (on_poll_) {
     on_poll_();
   }
   if (next_live_offset_.has_value()) {
     for (const auto& record : retained_) {
       if (record.offset == *next_live_offset_) {
         ++*next_live_offset_;
         return record;
       }
     }
   }
   return std::nullopt;
 }

  DirectKafkaPartitionOffsets offsets() override {
    calls_.emplace_back("offsets");
    if (on_offsets_) {
      on_offsets_();
    }
    return offset_range_;
  }

  std::vector<AssignedCommandRecord> read_retained_batch(
      RecordOffset first,
      RecoveryNextOffset end,
      std::size_t maximum_records) override {
    const auto first_offset = first.value;
    const auto end_offset = end.value;
    ++read_batch_calls_;
    maximum_requested_batch_size_ =
        std::max(maximum_requested_batch_size_, maximum_records);
    calls_.push_back("read:" + std::to_string(first_offset) + ":" +
                     std::to_string(end_offset) + ":" +
                     std::to_string(maximum_records));
    if (on_read_) {
      on_read_();
    }
    if (throw_on_read_) {
      throw std::runtime_error("retained read failed");
    }
    std::vector<AssignedCommandRecord> batch;
    for (const auto& record : retained_) {
      if (record.offset >= first_offset && record.offset < end_offset) {
        batch.push_back(record);
        if (batch.size() == maximum_records) {
          break;
        }
      }
    }
    return batch;
  }

  void seek(std::int64_t next_offset) override {
    calls_.push_back("seek:" + std::to_string(next_offset));
    seek_offsets_.push_back(next_offset);
    if (throw_on_seek_) {
      throw std::runtime_error("recovery seek failed");
    }
    next_live_offset_ = next_offset;
  }

  void set_offset_range(DirectKafkaPartitionOffsets offsets) {
    offset_range_ = offsets;
  }

  void set_retained_records(std::vector<AssignedCommandRecord> records) {
    retained_ = std::move(records);
  }

  void reserve_retained_records(std::size_t count) { retained_.reserve(count); }

  void append_retained_record(AssignedCommandRecord record) {
    retained_.push_back(std::move(record));
  }

  void set_on_offsets(std::function<void()> callback) {
    on_offsets_ = std::move(callback);
  }

  void set_on_read(std::function<void()> callback) { on_read_ = std::move(callback); }
  void set_on_poll(std::function<void()> callback) { on_poll_ = std::move(callback); }
  void fail_reads() { throw_on_read_ = true; }
  void fail_seeks() { throw_on_seek_ = true; }

  [[nodiscard]] const std::vector<std::int64_t>& seek_offsets() const {
    return seek_offsets_;
  }

  [[nodiscard]] std::size_t read_batch_calls() const {
    return read_batch_calls_;
  }

  [[nodiscard]] std::size_t maximum_requested_batch_size() const {
    return maximum_requested_batch_size_;
  }

  [[nodiscard]] const std::vector<std::string>& calls() const { return calls_; }

 private:
  DirectKafkaPartitionOffsets offset_range_{
      .earliest_retained_offset = 0, .end_offset = 0, .committed_offset = 0};
  std::vector<AssignedCommandRecord> retained_;
  std::optional<DirectKafkaPartitionAssignment> assigned_;
  std::vector<std::int64_t> seek_offsets_;
  std::size_t read_batch_calls_{};
  std::size_t maximum_requested_batch_size_{};
  std::vector<std::string> calls_;
  std::function<void()> on_offsets_;
  std::function<void()> on_read_;
  std::function<void()> on_poll_;
  bool throw_on_read_{};
  bool throw_on_seek_{};
  std::optional<std::int64_t> next_live_offset_;
};

TEST(MatchingPartitionRuntimeDriverTest, AtomicDriverCommitsBarrierAndOutputWithoutSeparateOffsets) {
  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  consumer.set_offset_range({.earliest_retained_offset = 0, .end_offset = kOpenAndOrderEndOffset,
                             .committed_offset = 0});
  consumer.set_retained_records({open_record(0), order_record(1)});
  RecordingAtomicPublisher publisher;
  MatchingPartitionRuntimeDriver driver(consumer, replay, publisher, nullptr,
                                        sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start(kNoShutdownRequested));
  ASSERT_EQ(publisher.initializations, 1);
  ASSERT_EQ(consumer.seek_offsets(), std::vector<std::int64_t>{0});
  EXPECT_EQ(replay.status().state, PartitionSessionState::kAwaitingOpen);
  EXPECT_TRUE(publisher.attempted_offsets.empty());
  EXPECT_EQ(driver.run_once(kNoShutdownRequested), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(publisher.committed.size(), 1U);
  EXPECT_TRUE(publisher.committed.front().empty());
  EXPECT_EQ(replay.status().highest_contiguous_completed_offset, 0);
  EXPECT_EQ(driver.run_once(kNoShutdownRequested), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(publisher.committed.size(), 2U);
  ASSERT_EQ(publisher.committed.back().size(), 1U);
  EXPECT_EQ(publisher.attempted_offsets, (std::vector<std::int64_t>{0, 1}));
  EXPECT_EQ(replay.status().highest_contiguous_completed_offset, 1);
}

TEST(MatchingPartitionRuntimeDriverTest, StopDuringPollDoesNotAdmitReturnedCommand) {
  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  consumer.set_offset_range({.earliest_retained_offset = 0,
                             .end_offset = 1, .committed_offset = 0});
  consumer.set_retained_records({open_record(0)});
  std::atomic<bool> stop{false};
  RecordingAtomicPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());
  ASSERT_TRUE(driver.start(stop));
  consumer.set_on_poll([&] { stop.store(true, std::memory_order_relaxed); });

  EXPECT_EQ(driver.run_once(stop), MatchingPartitionDriverStep::kStopped);
  EXPECT_EQ(replay.status().state, PartitionSessionState::kAwaitingOpen);
  EXPECT_EQ(replay.status().pending_input_count, 0U);
  EXPECT_TRUE(publisher.attempted_offsets.empty());
  EXPECT_TRUE(driver.failure_reason().empty());
  EXPECT_TRUE(driver.shutdown(kBrokerShutdownTimeout));
  EXPECT_TRUE(publisher.runtime_revoked);
}

TEST(MatchingPartitionRuntimeDriverTest, StopDuringInitializationDoesNotReadRecoveryBoundary) {
  for (const bool native_completed : {true, false}) {
    SCOPED_TRACE(native_completed);
    auto replay = coordinator();
    RetainedRecoveryConsumer consumer;
    std::atomic<bool> stop{false};
    RecordingAtomicPublisher publisher;
    publisher.initialize_ok = native_completed;
    publisher.before_initialize = [&] { stop.store(true, std::memory_order_relaxed); };
    MatchingPartitionRuntimeDriver driver(
        consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

    EXPECT_FALSE(driver.start(stop));
    EXPECT_EQ(consumer.calls(), std::vector<std::string>{"assign"});
    EXPECT_TRUE(driver.failure_reason().empty());
    EXPECT_TRUE(driver.shutdown(kBrokerShutdownTimeout));
    EXPECT_TRUE(publisher.runtime_revoked);
  }
}

TEST(MatchingPartitionRuntimeDriverTest, StopDuringInitializationPreservesNativeFailure) {
  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  std::atomic<bool> stop{false};
  RecordingAtomicPublisher publisher;
  publisher.initialize_ok = false;
  publisher.failure = "MATCHING_TRANSACTION_INITIALIZATION_INTERRUPTED stage=init";
  publisher.before_initialize = [&] { stop.store(true, std::memory_order_relaxed); };
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());
  EXPECT_FALSE(driver.start(stop));
  EXPECT_EQ(consumer.calls(), std::vector<std::string>{"assign"});
  EXPECT_EQ(driver.failure_reason(), publisher.failure);
  EXPECT_FALSE(driver.shutdown(kBrokerShutdownTimeout));
}

TEST(MatchingPartitionRuntimeDriverTest, StopDuringRetainedReadDoesNotReplayOrSeek) {
  constexpr auto kReplayRead = 2U;
  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  consumer.set_offset_range({.earliest_retained_offset = 0,
                             .end_offset = kOpenAndOrderEndOffset,
                             .committed_offset = kOpenAndOrderEndOffset});
  consumer.set_retained_records({open_record(0), order_record(1)});
  std::atomic<bool> stop{false};
  consumer.set_on_read([&] {
    if (consumer.read_batch_calls() == kReplayRead) {
      stop.store(true, std::memory_order_relaxed);
    }
  });
  RecordingAtomicPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

  EXPECT_FALSE(driver.start(stop));
  EXPECT_EQ(replay.status().state, PartitionSessionState::kAwaitingOpen);
  EXPECT_FALSE(replay.status().highest_contiguous_completed_offset);
  EXPECT_TRUE(consumer.seek_offsets().empty());
  EXPECT_TRUE(publisher.attempted_offsets.empty());
  EXPECT_TRUE(driver.failure_reason().empty());
  EXPECT_TRUE(driver.shutdown(kBrokerShutdownTimeout));
}

TEST(MatchingPartitionRuntimeDriverTest, AtomicUnknownCommitFailsClosedWithoutLocalProgress) {
  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  consumer.set_offset_range({.earliest_retained_offset = 0, .end_offset = kOpenAndOrderEndOffset,
                             .committed_offset = 0});
  consumer.set_retained_records({open_record(0), order_record(1)});
  RecordingAtomicPublisher publisher;
  publisher.commit_ok = false;
  publisher.failure = "stage=commit native_commit=unconfirmed code=-185";
  const auto expected_reason = publisher.failure + " source_offset=0 outputs=0";
  bool logged = false;
  const auto previous_logger = spdlog::default_logger();
  const auto sink = std::make_shared<spdlog::sinks::callback_sink_mt>(
      [&](const spdlog::details::log_msg&) { logged = true; });
  const auto logger = std::make_shared<spdlog::logger>("commit-test", sink);
  logger->set_level(spdlog::level::trace);
  spdlog::set_default_logger(logger);
  try {
    MatchingPartitionRuntimeDriver driver(consumer, replay, publisher, nullptr,
                                          sanitizer_tolerant_supervisor_options());
    EXPECT_EQ((std::pair{driver.start(kNoShutdownRequested), driver.run_once(kNoShutdownRequested)}),
              (std::pair{true, MatchingPartitionDriverStep::kFailedClosed}));
    EXPECT_EQ(driver.failure_reason(), expected_reason);
    EXPECT_EQ((std::tuple{publisher.attempted_offsets, publisher.committed.empty(),
                          replay.status().highest_contiguous_completed_offset.has_value()}),
              (std::tuple{std::vector<std::int64_t>{0}, true, false}));
    EXPECT_EQ((std::tuple{driver.run_once(kNoShutdownRequested), publisher.attempted_offsets.size(),
                          replay.status().reason,
                          driver.shutdown(kBrokerShutdownTimeout),
                          replay.status().reason}),
              (std::tuple{MatchingPartitionDriverStep::kFailedClosed, 1U,
                          expected_reason, false, expected_reason}));
    EXPECT_EQ(std::ranges::count(consumer.calls(), "poll"), 1);
  } catch (...) {
    spdlog::set_default_logger(previous_logger);
    throw;
  }
  spdlog::set_default_logger(previous_logger);
  EXPECT_FALSE(logged);
}

TEST(MatchingPartitionRuntimeDriverTest, AtomicDecodeFailurePreservesTerminalReason) {
  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  consumer.set_offset_range({.earliest_retained_offset = 0, .end_offset = kOpenAndOrderEndOffset,
                             .committed_offset = 0});
  auto malformed = order_record(1);
  malformed.value = "\x80";
  consumer.set_retained_records({open_record(0), malformed});
  RecordingAtomicPublisher publisher;
  MatchingPartitionRuntimeDriver driver(consumer, replay, publisher, nullptr,
                                        sanitizer_tolerant_supervisor_options());
  EXPECT_EQ((std::tuple{driver.start(kNoShutdownRequested), driver.run_once(kNoShutdownRequested), driver.run_once(kNoShutdownRequested),
                        driver.failure_reason(), driver.shutdown(kBrokerShutdownTimeout)}),
            (std::tuple{true, MatchingPartitionDriverStep::kProcessed,
                        MatchingPartitionDriverStep::kFailedClosed,
                        "MATCHING_COMMAND_DECODE_INVALID_PAYLOAD", false}));
  const auto status = replay.status();
  EXPECT_EQ((std::tie(status.reason, publisher.attempted_offsets, status.pending_input_count)),
            (std::tuple{"MATCHING_COMMAND_DECODE_INVALID_PAYLOAD",
                        std::vector<std::int64_t>{0}, 0U}));
}

TEST(MatchingPartitionRuntimeDriverTest, ConfirmedAtomicCommitWithoutLocalAckFailsClosed) {
  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  consumer.set_offset_range({.earliest_retained_offset = 0, .end_offset = kOpenAndOrderEndOffset,
                             .committed_offset = 0});
  consumer.set_retained_records({open_record(0), order_record(1)});
  RecordingAtomicPublisher publisher;
  publisher.after_commit = [&] {
    replay.record_runtime_failure("MATCHING_TEST_LOCAL_ACK_FAILURE");
  };
  MatchingPartitionRuntimeDriver driver(consumer, replay, publisher, nullptr,
                                        sanitizer_tolerant_supervisor_options());
  ASSERT_TRUE(driver.start(kNoShutdownRequested));
  EXPECT_EQ(driver.run_once(kNoShutdownRequested), MatchingPartitionDriverStep::kFailedClosed);
  ASSERT_EQ(publisher.committed.size(), 1U);
  EXPECT_FALSE(replay.status().highest_contiguous_completed_offset.has_value());
  EXPECT_EQ(replay.status().pending_input_count, 1U);
  EXPECT_EQ(driver.run_once(kNoShutdownRequested), MatchingPartitionDriverStep::kFailedClosed);
  EXPECT_EQ(publisher.attempted_offsets, std::vector<std::int64_t>{0});
  EXPECT_FALSE(driver.shutdown(kBrokerShutdownTimeout));
}

TEST(MatchingPartitionRuntimeDriverTest, AtomicMultiOutputAndDuplicateCommitAsWholeCommands) {
  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  consumer.set_offset_range({.earliest_retained_offset = 0, .end_offset = kAtomicCrossingEndOffset,
                             .committed_offset = 0});
  auto taker = matched_order_record(kAtomicCrossingOffset, kFixtureSecondOrderCommandIndex,
                                   simplematch::v1::SIDE_BUY,
                                   kAtomicCrossingQuantityShares, simplematch::v1::TIME_IN_FORCE_IOC);
  auto duplicate = taker;
  duplicate.offset = kAtomicDuplicateOffset;
  consumer.set_retained_records({open_record(0), order_record(1), taker, duplicate});
  RecordingAtomicPublisher publisher;
  MatchingPartitionRuntimeDriver driver(consumer, replay, publisher, nullptr,
                                        sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start(kNoShutdownRequested));
  for (int input = 0; input < kAtomicCrossingEndOffset; ++input) {
    ASSERT_EQ(driver.run_once(kNoShutdownRequested), MatchingPartitionDriverStep::kProcessed);
  }
  ASSERT_EQ(publisher.committed.size(), 4U);
  EXPECT_TRUE(publisher.committed[0].empty());
  ASSERT_EQ(publisher.committed[1].size(), 1U);
  ASSERT_EQ(publisher.committed[2].size(), 2U);
  EXPECT_TRUE(publisher.committed[3].empty());
  EXPECT_EQ(publisher.attempted_offsets,
            (std::vector<std::int64_t>{0, 1, 2, 3}));
  EXPECT_EQ(replay.status().highest_contiguous_completed_offset, 3);
  simplematch::v1::matching::MatchingEvent trade;
  simplematch::v1::matching::MatchingEvent cancelled;
  ASSERT_TRUE(trade.ParseFromString(publisher.committed[2][0].value));
  ASSERT_TRUE(cancelled.ParseFromString(publisher.committed[2][1].value));
  EXPECT_TRUE(trade.has_trade_executed());
  EXPECT_TRUE(cancelled.has_order_cancelled());
}

TEST(MatchingPartitionRuntimeDriverTest, AtomicSupervisorFailureDuringPublicationNeverCommits) {
  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  consumer.set_offset_range({.earliest_retained_offset = 0, .end_offset = 1,
                             .committed_offset = 0});
  consumer.set_retained_records({open_record(0)});
  RecordingAtomicPublisher publisher;
  publisher.before_commit = [&](std::span<const MatchingEventRecord>) {
    const auto decoded = MatchingCommandDecoder{}.decode(unknown_instrument_order_record(1).value);
    ASSERT_TRUE(decoded.accepted());
    ASSERT_TRUE(replay.runtime().submit(decoded.command).has_value());
    for (int attempt = 0;
         attempt < kWriterFailureWaitAttempts && publisher.runtime_permitted(); ++attempt) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
  };
  MatchingPartitionRuntimeDriver driver(consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start(kNoShutdownRequested));
  EXPECT_EQ(driver.run_once(kNoShutdownRequested), MatchingPartitionDriverStep::kFailedClosed);
  EXPECT_FALSE(publisher.runtime_permitted());
  EXPECT_EQ(publisher.attempted_offsets, std::vector<std::int64_t>{0});
  EXPECT_TRUE(publisher.committed.empty());
  EXPECT_FALSE(replay.status().highest_contiguous_completed_offset.has_value());
  EXPECT_EQ(driver.run_once(kNoShutdownRequested), MatchingPartitionDriverStep::kFailedClosed);
}

TEST(MatchingPartitionRuntimeDriverTest, AtomicDriverTeardownRevokesCallback) {
  RecordingAtomicPublisher publisher;
  {
    auto replay = coordinator();
    RetainedRecoveryConsumer consumer;
    consumer.set_offset_range({.earliest_retained_offset = 0, .end_offset = 1,
                               .committed_offset = 0});
    consumer.set_retained_records({open_record(0)});
    MatchingPartitionRuntimeDriver driver(consumer, replay, publisher, nullptr,
                                          sanitizer_tolerant_supervisor_options());
    ASSERT_TRUE(driver.start(kNoShutdownRequested));
    ASSERT_EQ(driver.run_once(kNoShutdownRequested), MatchingPartitionDriverStep::kProcessed);
    EXPECT_TRUE(driver.shutdown(std::chrono::seconds(5)));
  }
  EXPECT_TRUE(publisher.runtime_revoked);
  EXPECT_FALSE(publisher.publish_command(1, {}, std::chrono::steady_clock::now() +
                                         std::chrono::seconds(1)));
  EXPECT_EQ(publisher.committed.size(), 1U);
}

TEST(MatchingPartitionRuntimeDriverTest, AtomicRecoveryUsesBrokerCommit) {
  constexpr auto kRefillRead = 3U;
  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  consumer.set_offset_range({.earliest_retained_offset = 0, .end_offset = kAtomicRecoveryEndOffset,
                             .committed_offset = kAtomicRecoveryNextOffset});
  consumer.set_retained_records({open_record(0)});
  consumer.set_on_read([&] {
    if (consumer.read_batch_calls() == kRefillRead) {
      consumer.set_retained_records(
          {open_record(0), order_record(1), order_record(kAtomicRecoveryNextOffset)});
    }
  });
  RecordingAtomicPublisher publisher;
  MatchingPartitionRuntimeDriver driver(consumer, replay, publisher, nullptr,
                                        sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start(kNoShutdownRequested));
  EXPECT_EQ(publisher.initializations, 1);
  EXPECT_TRUE(publisher.committed.empty());
  EXPECT_EQ(consumer.seek_offsets(), std::vector<std::int64_t>{2});
  EXPECT_EQ(consumer.calls(),
            (std::vector<std::string>{"assign", "offsets", "offsets", "read:0:1:1",
                                      "read:0:2:1024", "read:1:2:1024", "seek:2",
                                      "offsets"}));
  EXPECT_EQ(replay.status().highest_contiguous_completed_offset, 1);
  EXPECT_EQ(driver.run_once(kNoShutdownRequested), MatchingPartitionDriverStep::kProcessed);
  EXPECT_EQ(publisher.attempted_offsets, std::vector<std::int64_t>{2});
  EXPECT_EQ(replay.status().highest_contiguous_completed_offset, 2);
}

TEST(MatchingPartitionRuntimeDriverTest, DistinctCapacityIncludesBarriersAcrossReplay) {
  constexpr std::int64_t kFirstOrderOffset = 2;
  constexpr auto kEndOffset = kFirstOrderOffset + 1;
  PartitionReplayCoordinator replay(assignment(), identity(), core(),
                                    kFixtureInputCapacity, 1);
  RetainedRecoveryConsumer consumer;
  consumer.set_offset_range({.earliest_retained_offset = 0, .end_offset = kEndOffset,
                             .committed_offset = kFirstOrderOffset});
  consumer.set_retained_records(
      {open_record(0), open_record(1), order_record(kFirstOrderOffset)});
  RecordingAtomicPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start(kNoShutdownRequested));
  EXPECT_EQ(replay.status().highest_contiguous_completed_offset, 1);
  EXPECT_EQ(driver.run_once(kNoShutdownRequested), MatchingPartitionDriverStep::kFailedClosed);
  EXPECT_EQ(replay.status().reason, "MATCHING_COMMAND_DEDUPLICATION_CAPACITY_EXHAUSTED");
  EXPECT_TRUE(publisher.attempted_offsets.empty());
}

TEST(MatchingPartitionRuntimeDriverTest, AtomicRecoveryCannotSkipRestingOrderAtDuplicateOpen) {
  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  consumer.set_offset_range({.earliest_retained_offset = 0, .end_offset = kDuplicateOpenEndOffset,
                             .committed_offset = kDuplicateOpenBuyOffset});
  consumer.set_retained_records({open_record(0),
      matched_order_record(1, kDuplicateOpenSellSerial, simplematch::v1::SIDE_SELL),
      open_record(kDuplicateOpenOffset),
      matched_order_record(kDuplicateOpenBuyOffset, kDuplicateOpenBuySerial,
                           simplematch::v1::SIDE_BUY)});
  RecordingAtomicPublisher publisher;
  MatchingPartitionRuntimeDriver driver(consumer, replay, publisher, nullptr,
                                        sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start(kNoShutdownRequested));
  EXPECT_EQ(replay.status().state, PartitionSessionState::kOpen);
  EXPECT_EQ(consumer.seek_offsets(), std::vector<std::int64_t>{3});
  ASSERT_EQ(driver.run_once(kNoShutdownRequested), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(publisher.committed.size(), 1U);
  ASSERT_FALSE(publisher.committed.front().empty());
  simplematch::v1::matching::MatchingEvent event;
  ASSERT_TRUE(event.ParseFromString(publisher.committed.front().front().value));
  EXPECT_TRUE(event.has_trade_executed())
      << "the buy must match the resting sell reconstructed from the first Open Barrier";
}

TEST(MatchingPartitionRuntimeDriverTest,
     PublisherExceptionRetainsUncommittedEventForDeterministicKafkaReplay) {
  auto original_core = core();
  const auto* original_core_view = original_core.get();
  PartitionReplayCoordinator original(
      assignment(), identity(), std::move(original_core), kFixtureInputCapacity,
      kFixtureMaximumDistinctCommands);
  RetainedRecoveryConsumer consumer;
  consumer.set_offset_range({.earliest_retained_offset = 0, .end_offset = kOpenAndOrderEndOffset,
                             .committed_offset = 0});
  consumer.set_retained_records({open_record(0), order_record(1)});
  RecordingAtomicPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, original, publisher, nullptr, sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start(kNoShutdownRequested));
  ASSERT_EQ(driver.run_once(kNoShutdownRequested), MatchingPartitionDriverStep::kProcessed);
  std::vector<MatchingEventRecord> attempted;
  publisher.before_commit = [&](std::span<const MatchingEventRecord> records) {
    attempted.assign(records.begin(), records.end());
    throw std::runtime_error("simulated publication exception");
  };

  EXPECT_EQ(driver.run_once(kNoShutdownRequested), MatchingPartitionDriverStep::kFailedClosed);
  EXPECT_FALSE(driver.shutdown(std::chrono::seconds(5)));
  ASSERT_EQ(attempted.size(), 1U);
  EXPECT_EQ(publisher.attempted_offsets, (std::vector<std::int64_t>{0, 1}));
  ASSERT_EQ(publisher.committed.size(), 1U);
  EXPECT_EQ(original.status().highest_contiguous_completed_offset, 0);
  EXPECT_EQ(original.status().pending_input_count, 1U);
  EXPECT_EQ(original.status().pending_publication_count, 1U);
  EXPECT_EQ(original_core_view->resting_order_count(
                test_support::checked_optional(CoreInstrument::create("XTAI", "2330"))),
            1U);
  EXPECT_EQ(driver.failure_reason(),
            "MATCHING_TRANSACTION_PUBLICATION_EXCEPTION native_commit=unknown "
            "source_offset=1 outputs=1");
  const auto original_checksum = original_core_view->deterministic_state_checksum();

  auto replay_core = core();
  const auto* replay_core_view = replay_core.get();
  PartitionReplayCoordinator restarted(
      assignment(), identity(), std::move(replay_core), kFixtureInputCapacity,
      kFixtureMaximumDistinctCommands);
  RetainedRecoveryConsumer recovered_consumer;
  recovered_consumer.set_offset_range({.earliest_retained_offset = 0,
                                       .end_offset = kOpenAndOrderEndOffset,
                                       .committed_offset = 1});
  recovered_consumer.set_retained_records({open_record(0), order_record(1)});
  RecordingAtomicPublisher recovered_publisher;
  MatchingPartitionRuntimeDriver recovered_driver(
      recovered_consumer, restarted, recovered_publisher, nullptr,
      sanitizer_tolerant_supervisor_options());
  ASSERT_TRUE(recovered_driver.start(kNoShutdownRequested));
  ASSERT_EQ(recovered_driver.run_once(kNoShutdownRequested), MatchingPartitionDriverStep::kProcessed);
  ASSERT_TRUE(recovered_driver.shutdown(std::chrono::seconds(5)));
  ASSERT_EQ(recovered_publisher.committed.size(), 1U);
  ASSERT_EQ(recovered_publisher.committed.front().size(), 1U);
  const auto& replayed = recovered_publisher.committed.front().front();
  const auto& expected = attempted.front();
  EXPECT_EQ((std::tie(replayed.key, replayed.value, replayed.partition_id,
                      replayed.source_input_offset, replayed.output_index)),
            (std::tie(expected.key, expected.value, expected.partition_id,
                      expected.source_input_offset, expected.output_index)));
  EXPECT_EQ(replay_core_view->deterministic_state_checksum(), original_checksum);
}

TEST(MatchingPartitionRuntimeDriverTest,
     ShutdownLeavesPendingCommandUncommitted) {
  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  consumer.set_offset_range({.earliest_retained_offset = 0, .end_offset = kOpenAndOrderEndOffset,
                             .committed_offset = 0});
  consumer.set_retained_records({open_record(0), order_record(1)});
  RecordingAtomicPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start(kNoShutdownRequested));
  ASSERT_EQ(driver.run_once(kNoShutdownRequested), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(replay.ingest_for_threaded_writer(order_record(1)),
            PartitionReplayResult::kAccepted);
  ASSERT_EQ(replay.status().pending_input_count, 1U);

  const std::atomic<bool> stop{true};
  EXPECT_EQ(driver.run_once(stop), MatchingPartitionDriverStep::kStopped);
  EXPECT_TRUE(driver.shutdown(std::chrono::seconds(5)));
  EXPECT_EQ(driver.run_once(kNoShutdownRequested), MatchingPartitionDriverStep::kFailedClosed);
  EXPECT_EQ(replay.status().pending_input_count, 1U);
  EXPECT_EQ(publisher.attempted_offsets, std::vector<std::int64_t>{0});
  EXPECT_EQ(publisher.committed.size(), 1U);
  EXPECT_EQ(replay.status().highest_contiguous_completed_offset, 0);
  EXPECT_TRUE(publisher.runtime_revoked);
}

TEST(MatchingPartitionRuntimeDriverTest,
     ShutdownRequiresAStartedRuntime) {
  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  RecordingAtomicPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

  EXPECT_FALSE(driver.shutdown(std::chrono::seconds(5)));
  EXPECT_FALSE(driver.shutdown(std::chrono::seconds(5)));
  EXPECT_TRUE(publisher.attempted_offsets.empty());
}

TEST(MatchingPartitionRuntimeDriverTest,
     ShutdownDoesNotPublishAfterCoordinatorFailsClosed) {
  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  consumer.set_offset_range({.earliest_retained_offset = 0, .end_offset = kOpenAndOrderEndOffset,
                             .committed_offset = 0});
  consumer.set_retained_records({open_record(0), order_record(1)});
  RecordingAtomicPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start(kNoShutdownRequested));
  ASSERT_EQ(driver.run_once(kNoShutdownRequested), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(replay.ingest_for_threaded_writer(order_record(1)),
            PartitionReplayResult::kAccepted);
  replay.record_runtime_failure("MATCHING_TEST_TERMINAL_FAILURE");

  EXPECT_FALSE(driver.shutdown(std::chrono::seconds(5)));
  EXPECT_EQ(replay.status().state, PartitionSessionState::kFailedClosed);
  EXPECT_EQ(publisher.attempted_offsets, std::vector<std::int64_t>{0});
  EXPECT_EQ(replay.status().highest_contiguous_completed_offset, 0);
}

TEST(MatchingPartitionRuntimeDriverTest, PropagatesUnknownInstrumentFailureWithoutTeardownCrash) {
  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  consumer.set_offset_range({.earliest_retained_offset = 0, .end_offset = kOpenAndOrderEndOffset,
                             .committed_offset = 0});
  consumer.set_retained_records({open_record(0), unknown_instrument_order_record(1)});
  RecordingAtomicPublisher publisher;
  auto options = sanitizer_tolerant_supervisor_options();
  options.output_drain_timeout = std::chrono::milliseconds(kShortDrainTimeoutMillis);
  MatchingPartitionRuntimeDriver driver(consumer, replay, publisher, nullptr, options);

  ASSERT_TRUE(driver.start(kNoShutdownRequested));
  ASSERT_EQ(driver.run_once(kNoShutdownRequested), MatchingPartitionDriverStep::kProcessed);
  EXPECT_EQ(driver.run_once(kNoShutdownRequested), MatchingPartitionDriverStep::kFailedClosed);
  EXPECT_EQ(replay.status().state, PartitionSessionState::kFailedClosed);
  EXPECT_EQ(replay.status().reason, "MATCHING_CORE_UNKNOWN_INSTRUMENT");
  EXPECT_EQ(publisher.attempted_offsets, std::vector<std::int64_t>{0});
  EXPECT_EQ(replay.status().highest_contiguous_completed_offset, 0);
}

TEST(MatchingPartitionRuntimeDriverTest, ReplaysTheLocalFullDayEnvelopeInBoundedBatches) {
  constexpr std::size_t kCommandsPerLocalDay = 10'000;
  constexpr std::int64_t kOpenOffset = 0;
  auto replay = PartitionReplayCoordinator(
      assignment(), identity(), core(), kFixtureInputCapacity,
      kFixtureMaximumDistinctCommands);
  RetainedRecoveryConsumer consumer;
  consumer.set_offset_range(
      {.earliest_retained_offset = kOpenOffset,
       .end_offset =
           kOpenOffset + static_cast<std::int64_t>(kCommandsPerLocalDay) + 1,
       .committed_offset =
           kOpenOffset + static_cast<std::int64_t>(kCommandsPerLocalDay) + 1});
  consumer.reserve_retained_records(kCommandsPerLocalDay + 1);
  consumer.append_retained_record(open_record(kOpenOffset));
  for (std::size_t index = 0; index < kCommandsPerLocalDay / kCommandsPerTradePair; ++index) {
    const auto sell_offset = kOpenOffset + 1 + static_cast<std::int64_t>(index * 2);
    consumer.append_retained_record(matched_order_record(
        sell_offset, static_cast<std::uint64_t>((index * kCommandsPerTradePair) + kSellCommandIdBase),
        simplematch::v1::SIDE_SELL));
    consumer.append_retained_record(matched_order_record(
        sell_offset + 1, static_cast<std::uint64_t>((index * kCommandsPerTradePair) + kBuyCommandIdBase),
        simplematch::v1::SIDE_BUY));
  }
  RecordingAtomicPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start(kNoShutdownRequested)) << replay.status().reason;
  EXPECT_EQ(consumer.maximum_requested_batch_size(), kFixtureInputCapacity);
  EXPECT_EQ(consumer.read_batch_calls(),
            1 + ((kCommandsPerLocalDay + kFixtureInputCapacity) / kFixtureInputCapacity));
  EXPECT_EQ(
      consumer.seek_offsets(),
      std::vector<std::int64_t>{
          kOpenOffset + static_cast<std::int64_t>(kCommandsPerLocalDay) + 1});
  EXPECT_EQ(replay.status().state, PartitionSessionState::kOpen);
  EXPECT_EQ(replay.status().pending_input_count, 0U);
  EXPECT_EQ(replay.status().pending_publication_count, 0U);
  EXPECT_TRUE(publisher.attempted_offsets.empty());

  EXPECT_TRUE(driver.shutdown(std::chrono::seconds(10)));
}

TEST(MatchingPartitionRuntimeDriverTest, MissingCommittedHistoryFailsClosed) {
  constexpr std::int64_t kOpenOffset = 0;
  constexpr std::int64_t kBrokerNext = 4;
  for (const bool has_later_record : {false, true}) {
    SCOPED_TRACE(has_later_record);
    auto replay = coordinator();
    RetainedRecoveryConsumer consumer;
    consumer.set_offset_range({.earliest_retained_offset = kOpenOffset,
                               .end_offset = kBrokerNext,
                               .committed_offset = kBrokerNext});
    consumer.set_retained_records({open_record(kOpenOffset), order_record(1)});
    if (has_later_record) {
      consumer.append_retained_record(order_record(kBrokerNext - 1));
    }
    RecordingAtomicPublisher publisher;
    MatchingPartitionRuntimeDriver driver(
        consumer, replay, publisher, nullptr,
        sanitizer_tolerant_supervisor_options());

    EXPECT_FALSE(driver.start(kNoShutdownRequested));
    EXPECT_EQ(replay.status().reason, "MATCHING_REPLAY_RETENTION_GAP");
    EXPECT_EQ(driver.failure_reason(),
              "MATCHING_REPLAY_RETENTION_GAP partition=0 result=4 offset=2");
    EXPECT_EQ(replay.status().highest_contiguous_completed_offset, 1);
    EXPECT_TRUE(consumer.seek_offsets().empty());
    EXPECT_TRUE(publisher.attempted_offsets.empty());
  }
}

TEST(MatchingPartitionRuntimeDriverTest, MissingOrInvalidCommitNeverStartsConsumption) {
  for (const auto committed :
       {std::optional<std::int64_t>{}, std::optional<std::int64_t>{-1},
        std::optional<std::int64_t>{kOpenAndOrderEndOffset + 1}}) {
    auto replay = coordinator();
    RetainedRecoveryConsumer consumer;
    consumer.set_offset_range({.earliest_retained_offset = 0,
                               .end_offset = kOpenAndOrderEndOffset,
                               .committed_offset = committed});
    consumer.set_retained_records({open_record(0), order_record(1)});
    RecordingAtomicPublisher publisher;
    MatchingPartitionRuntimeDriver driver(
        consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());
    EXPECT_FALSE(driver.start(kNoShutdownRequested));
    EXPECT_EQ(driver.run_once(kNoShutdownRequested), MatchingPartitionDriverStep::kFailedClosed);
    EXPECT_TRUE(consumer.seek_offsets().empty());
    EXPECT_TRUE(publisher.attempted_offsets.empty());
  }
}

TEST(MatchingPartitionRuntimeDriverTest, OversizedRetainedBatchFailsBeforeProcessing) {
  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  consumer.set_offset_range({.earliest_retained_offset = 0,
                             .end_offset = kOpenAndOrderEndOffset,
                             .committed_offset = kOpenAndOrderEndOffset});
  consumer.set_retained_records({open_record(0), order_record(1), order_record(1)});
  RecordingAtomicPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

  EXPECT_FALSE(driver.start(kNoShutdownRequested));
  EXPECT_EQ(replay.status().reason, "MATCHING_REPLAY_BATCH_CAPACITY_EXCEEDED");
  EXPECT_FALSE(replay.status().highest_contiguous_completed_offset);
  EXPECT_TRUE(consumer.seek_offsets().empty());
  EXPECT_TRUE(publisher.attempted_offsets.empty());
}

TEST(MatchingPartitionRuntimeDriverTest, ChangedStableBoundaryNeverStartsReplay) {
  constexpr auto kRecoveryBoundarySample = 2U;
  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  consumer.set_offset_range({.earliest_retained_offset = 0,
                             .end_offset = kOpenAndOrderEndOffset,
                             .committed_offset = kOpenAndOrderEndOffset});
  consumer.set_retained_records({open_record(0), order_record(1)});
  std::size_t samples = 0;
  consumer.set_on_offsets([&] {
    if (++samples == kRecoveryBoundarySample) {
      consumer.set_offset_range({.earliest_retained_offset = 0,
                                 .end_offset = kOpenAndOrderEndOffset,
                                 .committed_offset = 1});
    }
  });
  RecordingAtomicPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

  EXPECT_FALSE(driver.start(kNoShutdownRequested));
  EXPECT_EQ(consumer.read_batch_calls(), 0U);
  EXPECT_TRUE(consumer.seek_offsets().empty());
  EXPECT_FALSE(replay.status().highest_contiguous_completed_offset);
  EXPECT_TRUE(publisher.attempted_offsets.empty());
}

TEST(MatchingPartitionRuntimeDriverTest,
     RetainedReaderExceptionsEscapeStartupWithoutSeekOrPublication) {
  constexpr auto kAnchorRead = 1U;
  constexpr auto kReplayRead = 2U;
  for (const std::size_t failing_read : {kAnchorRead, kReplayRead}) {
    SCOPED_TRACE(failing_read);
    auto replay = coordinator();
    RetainedRecoveryConsumer consumer;
    consumer.set_offset_range({.earliest_retained_offset = 0,
                               .end_offset = kOpenAndOrderEndOffset,
                               .committed_offset = kOpenAndOrderEndOffset});
    consumer.set_retained_records({open_record(0), order_record(1)});
    consumer.set_on_read([&] {
      if (consumer.read_batch_calls() == failing_read) {
        consumer.fail_reads();
      }
    });
    RecordingAtomicPublisher publisher;
    MatchingPartitionRuntimeDriver driver(
        consumer, replay, publisher, nullptr,
        sanitizer_tolerant_supervisor_options());

    EXPECT_THROW(static_cast<void>(driver.start(kNoShutdownRequested)), std::runtime_error);
    std::vector<std::string> expected_calls{"assign", "offsets", "offsets", "read:0:1:1"};
    if (failing_read == kReplayRead) {
      expected_calls.emplace_back("read:0:2:1024");
    }
    EXPECT_EQ(consumer.calls(), expected_calls);
    EXPECT_EQ(replay.status().state, PartitionSessionState::kAwaitingOpen);
    EXPECT_FALSE(replay.status().highest_contiguous_completed_offset);
    EXPECT_TRUE(consumer.seek_offsets().empty());
    EXPECT_TRUE(publisher.attempted_offsets.empty());
  }
}

TEST(MatchingPartitionRuntimeDriverTest,
     SeekExceptionEscapesOnlyAfterRecoveryRestoresCommittedWatermark) {
  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  consumer.set_retained_records({open_record(0), order_record(1)});
  consumer.set_offset_range({.earliest_retained_offset = 0,
                             .end_offset = kOpenAndOrderEndOffset,
                             .committed_offset = kOpenAndOrderEndOffset});
  consumer.fail_seeks();
  RecordingAtomicPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  EXPECT_THROW(static_cast<void>(driver.start(kNoShutdownRequested)), std::runtime_error);
  EXPECT_EQ(consumer.calls(),
            (std::vector<std::string>{"assign", "offsets", "offsets", "read:0:1:1",
                                      "read:0:2:1024", "seek:2"}));
  EXPECT_EQ(replay.status().highest_contiguous_completed_offset, 1);
  EXPECT_EQ(replay.status().state, PartitionSessionState::kOpen);
  EXPECT_TRUE(publisher.attempted_offsets.empty());
}

TEST(MatchingPartitionRuntimeDriverTest, RejectsInvalidCommittedOffsetZeroAnchor) {
  constexpr auto kCommittedNext = 2;
  auto wrong_key = open_record(0);
  wrong_key.key = order_record(0).key;
  auto wrong_assignment = open_record(0);
  wrong_assignment.assignment.partition = 1;
  auto malformed = open_record(0);
  malformed.value = "\x80";
  auto wrong_image = open_record(0);
  simplematch::v1::matching::MatchingCommand command;
  ASSERT_TRUE(command.ParseFromString(wrong_image.value));
  command.mutable_open_barrier()->set_matching_image_digest(
      "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb");
  wrong_image.value = command.SerializeAsString();

  for (const auto& anchor : std::array<std::optional<AssignedCommandRecord>, 5>{
           std::nullopt, wrong_key, wrong_assignment, malformed, wrong_image}) {
    auto replay = coordinator();
    RetainedRecoveryConsumer consumer;
    consumer.set_offset_range({.earliest_retained_offset = 0,
                               .end_offset = kCommittedNext,
                               .committed_offset = kCommittedNext});
    std::vector<AssignedCommandRecord> records;
    if (anchor) {
      records.push_back(*anchor);
    }
    records.push_back(open_record(1));
    consumer.set_retained_records(std::move(records));
    RecordingAtomicPublisher publisher;
    MatchingPartitionRuntimeDriver driver(
        consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

    EXPECT_FALSE(driver.start(kNoShutdownRequested));
    EXPECT_EQ(driver.failure_reason(), "MATCHING_RECOVERY_OPEN_BARRIER_INVALID");
    EXPECT_EQ(consumer.read_batch_calls(), 1U);
    EXPECT_TRUE(consumer.seek_offsets().empty());
    EXPECT_TRUE(publisher.attempted_offsets.empty());
    EXPECT_FALSE(replay.status().highest_contiguous_completed_offset.has_value());
  }
}

TEST(MatchingPartitionRuntimeDriverTest, RejectsMissingRetainedOffsetZero) {
  constexpr auto kCommittedNext = 2;
  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  consumer.set_offset_range({.earliest_retained_offset = 1,
                             .end_offset = kCommittedNext,
                             .committed_offset = kCommittedNext});
  consumer.set_retained_records({open_record(1)});
  RecordingAtomicPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

  EXPECT_FALSE(driver.start(kNoShutdownRequested));
  EXPECT_EQ(driver.failure_reason(), "MATCHING_TRANSACTION_SOURCE_BOUNDARY_INVALID");
  EXPECT_EQ(consumer.read_batch_calls(), 0U);
  EXPECT_TRUE(consumer.seek_offsets().empty());
  EXPECT_TRUE(publisher.attempted_offsets.empty());
}

void build_seeded_command_log(std::vector<AssignedCommandRecord>& log) {
  constexpr auto kFirstSellSerial = 20;
  constexpr auto kSecondSellSerial = 22;
  constexpr auto kSecondSellOffset = 2;
  constexpr auto kCrossingBuyOffset = 3;
  constexpr auto kCancelOffset = 4;
  constexpr auto kCloseOffset = 5;
  auto two_fill_buy =
      matched_order_record(kCrossingBuyOffset, kSeededCrossingCommandIndex,
                           simplematch::v1::SIDE_BUY);
  simplematch::v1::matching::MatchingCommand decoded;
  ASSERT_TRUE(decoded.ParseFromString(two_fill_buy.value));
  decoded.mutable_new_order()->set_quantity_shares(kSeededCrossingQuantityShares);
  two_fill_buy.value = decoded.SerializeAsString();

  auto missing_cancel = base_command(indexed_uuid(kMissingCancelCommandSerial));
  auto* cancel = missing_cancel.mutable_cancel_order();
  cancel->set_order_id(indexed_uuid(kMissingOrderSerial));
  cancel->set_account_id(indexed_uuid(kMissingAccountSerial));
  cancel->mutable_instrument()->set_venue_mic("XTAI");
  cancel->mutable_instrument()->set_symbol("2330");
  cancel->set_side(simplematch::v1::SIDE_SELL);
  auto close = base_command(indexed_uuid(kSeededCloseCommandSerial));
  close.mutable_close_barrier();

  log = {
      open_record(0),
      matched_order_record(1, kFirstSellSerial,
                           simplematch::v1::SIDE_SELL),
      matched_order_record(kSecondSellOffset, kSecondSellSerial,
                           simplematch::v1::SIDE_SELL),
      two_fill_buy,
      {.assignment = assignment(),
       .offset = kCancelOffset,
       .key = missing_cancel.header().command_id(),
       .value = missing_cancel.SerializeAsString()},
      {.assignment = assignment(),
       .offset = kCloseOffset,
       .key = close.header().command_id(),
       .value = close.SerializeAsString()}};
}

TEST(MatchingPartitionRuntimeDriverTest,
     SameRawCommandLogProducesIdenticalEventsAfterAtomicRecovery) {
  constexpr std::int64_t kCommittedPrefix = 3;
  constexpr std::int64_t kEndOffset = 6;
  constexpr std::int64_t kFixedTradeTimestampMs = 1'786'410'000'500LL;
  constexpr std::array<std::size_t, kEndOffset> kExpectedOutputs{0, 1, 1, 2, 0, 0};
  std::int64_t fixed_time = kFixedTradeTimestampMs;
  const ExecutionClock fixed_clock{
      .read = [](void* state) noexcept { return *static_cast<const std::int64_t*>(state); },
      .context = &fixed_time};
  std::vector<AssignedCommandRecord> log;
  ASSERT_NO_FATAL_FAILURE(build_seeded_command_log(log));
  std::vector<std::vector<MatchingEventRecord>> first_outputs;
  std::uint64_t first_checksum{};

  for (const std::int64_t next : {std::int64_t{0}, kCommittedPrefix, kEndOffset}) {
    SCOPED_TRACE(next);
    auto engine = std::make_unique<DeterministicMatchingCore>(
        std::vector<CoreInstrument>{
            test_support::checked_optional(CoreInstrument::create("XTAI", "2330"))},
        kFixtureMaximumRestingOrdersPerInstrument, 0,
        MatchingTopologyProfile::kFivePartitions, fixed_clock);
    const auto* engine_view = engine.get();
    PartitionReplayCoordinator replay(
        assignment(), identity(), std::move(engine),
        kFixtureInputCapacity, kFixtureMaximumDistinctCommands);
    RetainedRecoveryConsumer consumer;
    consumer.set_offset_range({.earliest_retained_offset = 0, .end_offset = kEndOffset,
                               .committed_offset = next});
    consumer.set_retained_records(log);
    RecordingAtomicPublisher publisher;
    MatchingPartitionRuntimeDriver driver(
        consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

    ASSERT_TRUE(driver.start(kNoShutdownRequested));
    EXPECT_TRUE(publisher.attempted_offsets.empty());
    EXPECT_EQ(consumer.seek_offsets(), std::vector<std::int64_t>{next});
    for (auto offset = next; offset < kEndOffset; ++offset) {
      SCOPED_TRACE(offset);
      ASSERT_EQ(driver.run_once(kNoShutdownRequested), MatchingPartitionDriverStep::kProcessed);
      const auto batch_index = static_cast<std::size_t>(offset - next);
      ASSERT_EQ(publisher.committed.size(), batch_index + 1);
      ASSERT_EQ(publisher.attempted_offsets.size(), batch_index + 1);
      EXPECT_EQ(publisher.attempted_offsets.back(), offset);
      const auto& batch = publisher.committed.back();
      ASSERT_EQ(batch.size(), kExpectedOutputs.at(static_cast<std::size_t>(offset)));
      for (std::size_t index = 0; index < batch.size(); ++index) {
        const auto& record = batch.at(index);
        EXPECT_EQ(record.source_input_offset, offset);
        EXPECT_EQ(record.output_index, static_cast<std::int32_t>(index));
        if (next != 0) {
          const auto& expected = first_outputs.at(static_cast<std::size_t>(offset)).at(index);
          EXPECT_EQ((std::tie(record.key, record.value, record.partition_id,
                              record.source_input_offset, record.output_index)),
                    (std::tie(expected.key, expected.value, expected.partition_id,
                              expected.source_input_offset, expected.output_index)));
        }
      }
      EXPECT_EQ(replay.status().highest_contiguous_completed_offset,
                offset);
    }
    EXPECT_TRUE(driver.shutdown(std::chrono::seconds(5)));
    EXPECT_EQ(replay.status().state, PartitionSessionState::kClosed);
    EXPECT_EQ(replay.status().highest_contiguous_completed_offset,
              kEndOffset - 1);
    EXPECT_EQ(publisher.committed.size(), static_cast<std::size_t>(kEndOffset - next));
    EXPECT_EQ(replay.status().pending_input_count, 0U);
    EXPECT_EQ(replay.status().pending_publication_count, 0U);
    if (next == 0) {
      EXPECT_NE(publisher.committed.at(3).at(0).key, publisher.committed.at(3).at(1).key);
      first_outputs = std::move(publisher.committed);
      first_checksum = engine_view->deterministic_state_checksum();
    } else {
      EXPECT_EQ(engine_view->deterministic_state_checksum(), first_checksum);
    }
  }
}

class StubEventHistoryReader final : public CommittedEventHistoryReader {
 public:
  explicit StubEventHistoryReader(RetainedMatchingEventHistory history)
      : history_(std::move(history)) {}

  RetainedMatchingEventHistory read_committed_history(
      std::int32_t /*partition*/,
      const std::atomic<bool>& /*shutdown_requested*/) override {
    ++calls_;
    return history_;
  }

  [[nodiscard]] std::size_t calls() const noexcept { return calls_; }

 private:
  RetainedMatchingEventHistory history_;
  std::size_t calls_{};
};

TEST(MatchingPartitionRuntimeDriverTest,
     DefaultModePermitsBackwardsClockRegressionAndPreservesExactTimestamps) {
  constexpr std::int64_t kFirstTradeMs = 1'786'410'002'000LL;
  constexpr std::int64_t kRegressedTradeMs = 1'786'410'001'500LL;
  constexpr std::size_t kTickCount = 2;
  constexpr std::int64_t kTotalCommands = 5;
  constexpr std::int64_t kSecondOffset = 2;
  constexpr std::int64_t kThirdOffset = 3;
  constexpr std::int64_t kFourthOffset = 4;
  constexpr int kFirstSellSerial = 30;
  constexpr int kFirstBuySerial = 31;
  constexpr int kSecondSellSerial = 32;
  constexpr int kSecondBuySerial = 33;
  struct SequenceClock {
    std::array<std::int64_t, kTickCount> ticks{};
    std::size_t index{};

    static std::int64_t next(void* state) noexcept {
      auto* self = static_cast<SequenceClock*>(state);
      const auto value = self->ticks.at(self->index);
      if (self->index + 1U < self->ticks.size()) {
        ++self->index;
      }
      return value;
    }
  } sequence{.ticks = {kFirstTradeMs, kRegressedTradeMs}};

  auto engine = std::make_unique<DeterministicMatchingCore>(
      std::vector<CoreInstrument>{
          test_support::checked_optional(CoreInstrument::create("XTAI", "2330"))},
      kFixtureMaximumRestingOrdersPerInstrument, 0,
      MatchingTopologyProfile::kFivePartitions,
      ExecutionClock{.read = &SequenceClock::next, .context = &sequence});
  PartitionReplayCoordinator replay(
      assignment(), identity(), std::move(engine),
      kFixtureInputCapacity, kFixtureMaximumDistinctCommands);
  RetainedRecoveryConsumer consumer;
  consumer.set_offset_range({.earliest_retained_offset = 0, .end_offset = kTotalCommands,
                             .committed_offset = 0});
  consumer.set_retained_records({
      open_record(0),
      matched_order_record(1, kFirstSellSerial, simplematch::v1::SIDE_SELL),
      matched_order_record(kSecondOffset, kFirstBuySerial, simplematch::v1::SIDE_BUY),
      matched_order_record(kThirdOffset, kSecondSellSerial, simplematch::v1::SIDE_SELL),
      matched_order_record(kFourthOffset, kSecondBuySerial, simplematch::v1::SIDE_BUY)});
  RecordingAtomicPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start(kNoShutdownRequested));
  for (std::int64_t step = 0; step < kTotalCommands; ++step) {
    ASSERT_EQ(driver.run_once(kNoShutdownRequested), MatchingPartitionDriverStep::kProcessed);
  }
  ASSERT_EQ(publisher.committed.size(), static_cast<std::size_t>(kTotalCommands));
  simplematch::v1::matching::MatchingEvent first_trade;
  simplematch::v1::matching::MatchingEvent second_trade;
  ASSERT_TRUE(first_trade.ParseFromString(publisher.committed.at(kSecondOffset).front().value));
  ASSERT_TRUE(second_trade.ParseFromString(publisher.committed.at(kFourthOffset).front().value));
  EXPECT_EQ(first_trade.trade_executed().executed_at_unix_ms(), kFirstTradeMs);
  EXPECT_EQ(second_trade.trade_executed().executed_at_unix_ms(), kRegressedTradeMs);
  EXPECT_TRUE(driver.shutdown(kBrokerShutdownTimeout));
}

TEST(MatchingPartitionRuntimeDriverTest,
     StrictModeRestoresCommittedFloorAndFailsClosedBeforeCommitOnRegression) {
  constexpr std::int64_t kCommittedTradeMs = 1'786'410'005'000LL;
  constexpr std::int64_t kRegressedLiveMs = 1'786'410'004'999LL;
  constexpr std::int64_t kInitialEndOffset = 3;
  constexpr std::int64_t kTotalEndOffset = 5;
  constexpr std::int64_t kTradeCommandOffset = 2;
  constexpr std::int64_t kLiveSellOffset = 3;
  constexpr std::int64_t kLiveBuyOffset = 4;
  constexpr std::int64_t kRetainedEventsEndOffset = 4;
  constexpr std::int64_t kRetainedTradeEventOffset = 2;
  constexpr int kFirstSellSerial = 40;
  constexpr int kFirstBuySerial = 41;
  constexpr int kSecondSellSerial = 42;
  constexpr int kSecondBuySerial = 43;

  // Step 1: Produce committed events for offsets 0..2 (open, sell, buy->trade at kCommittedTradeMs).
  std::int64_t initial_clock_ms = kCommittedTradeMs;
  const ExecutionClock initial_clock{
      .read = [](void* state) noexcept { return *static_cast<const std::int64_t*>(state); },
      .context = &initial_clock_ms};
  auto initial_engine = std::make_unique<DeterministicMatchingCore>(
      std::vector<CoreInstrument>{
          test_support::checked_optional(CoreInstrument::create("XTAI", "2330"))},
      kFixtureMaximumRestingOrdersPerInstrument, 0,
      MatchingTopologyProfile::kFivePartitions, initial_clock);
  PartitionReplayCoordinator initial_replay(
      assignment(), identity(), std::move(initial_engine),
      kFixtureInputCapacity, kFixtureMaximumDistinctCommands,
      ExecutionTimePolicy::kEnforceMonotonic);
  const std::vector<AssignedCommandRecord> log{
      open_record(0),
      matched_order_record(1, kFirstSellSerial, simplematch::v1::SIDE_SELL),
      matched_order_record(kTradeCommandOffset, kFirstBuySerial, simplematch::v1::SIDE_BUY),
      matched_order_record(kLiveSellOffset, kSecondSellSerial, simplematch::v1::SIDE_SELL),
      matched_order_record(kLiveBuyOffset, kSecondBuySerial, simplematch::v1::SIDE_BUY)};
  RetainedRecoveryConsumer initial_consumer;
  initial_consumer.set_offset_range({.earliest_retained_offset = 0, .end_offset = kInitialEndOffset,
                                     .committed_offset = 0});
  initial_consumer.set_retained_records({log[0], log[1], log[kTradeCommandOffset]});
  RecordingAtomicPublisher initial_publisher;
  StubEventHistoryReader empty_history({.earliest_retained_offset = 0, .end_offset = 0,
                                        .committed_records = {}});
  MatchingPartitionRuntimeDriver initial_driver(
      initial_consumer, initial_replay, initial_publisher, nullptr,
      sanitizer_tolerant_supervisor_options(), &empty_history);

  ASSERT_TRUE(initial_driver.start(kNoShutdownRequested));
  EXPECT_EQ(empty_history.calls(), 1U);
  EXPECT_FALSE(initial_replay.last_committed_trade_time_ms().has_value());
  for (std::int64_t step = 0; step < kInitialEndOffset; ++step) {
    ASSERT_EQ(initial_driver.run_once(kNoShutdownRequested),
              MatchingPartitionDriverStep::kProcessed);
  }
  EXPECT_EQ(initial_replay.last_committed_trade_time_ms(), kCommittedTradeMs);
  EXPECT_TRUE(initial_driver.shutdown(kBrokerShutdownTimeout));

  // Build retained matching.events history with transaction commit-marker offset gaps (0, gap 1, 2, gap 3).
  RetainedMatchingEventHistory retained{
      .earliest_retained_offset = 0,
      .end_offset = kRetainedEventsEndOffset,
      .committed_records = {
          {.offset = 0, .key = initial_publisher.committed[1][0].key,
           .value = initial_publisher.committed[1][0].value},
          {.offset = kRetainedTradeEventOffset,
           .key = initial_publisher.committed[kTradeCommandOffset][0].key,
           .value = initial_publisher.committed[kTradeCommandOffset][0].value}}};

  // Step 2: Restart in strict mode with a regressed clock; equal-ms is allowed, regression fails closed before commit.
  std::int64_t restarted_clock_ms = kRegressedLiveMs;
  const ExecutionClock restarted_clock{
      .read = [](void* state) noexcept { return *static_cast<const std::int64_t*>(state); },
      .context = &restarted_clock_ms};
  auto restarted_engine = std::make_unique<DeterministicMatchingCore>(
      std::vector<CoreInstrument>{
          test_support::checked_optional(CoreInstrument::create("XTAI", "2330"))},
      kFixtureMaximumRestingOrdersPerInstrument, 0,
      MatchingTopologyProfile::kFivePartitions, restarted_clock);
  PartitionReplayCoordinator restarted_replay(
      assignment(), identity(), std::move(restarted_engine),
      kFixtureInputCapacity, kFixtureMaximumDistinctCommands,
      ExecutionTimePolicy::kEnforceMonotonic);
  RetainedRecoveryConsumer restarted_consumer;
  restarted_consumer.set_offset_range({.earliest_retained_offset = 0, .end_offset = kTotalEndOffset,
                                       .committed_offset = kInitialEndOffset});
  restarted_consumer.set_retained_records(log);
  RecordingAtomicPublisher restarted_publisher;
  StubEventHistoryReader history_reader(retained);
  MatchingPartitionRuntimeDriver restarted_driver(
      restarted_consumer, restarted_replay, restarted_publisher, nullptr,
      sanitizer_tolerant_supervisor_options(), &history_reader);

  ASSERT_TRUE(restarted_driver.start(kNoShutdownRequested));
  EXPECT_EQ(restarted_replay.last_committed_trade_time_ms(), kCommittedTradeMs);
  ASSERT_EQ(restarted_driver.run_once(kNoShutdownRequested),
            MatchingPartitionDriverStep::kProcessed);  // offset 3: sell rests
  EXPECT_EQ(restarted_publisher.attempted_offsets, std::vector<std::int64_t>{kLiveSellOffset});

  // Offset 4 crosses at kRegressedLiveMs < kCommittedTradeMs -> must fail closed before commit.
  EXPECT_EQ(restarted_driver.run_once(kNoShutdownRequested),
            MatchingPartitionDriverStep::kFailedClosed);
  EXPECT_EQ(restarted_driver.failure_reason(), "MATCHING_EXECUTION_TIME_REGRESSION");
  EXPECT_EQ(restarted_publisher.attempted_offsets, std::vector<std::int64_t>{kLiveSellOffset});
  EXPECT_EQ(restarted_replay.status().highest_contiguous_completed_offset, kLiveSellOffset);
}

TEST(MatchingPartitionRuntimeDriverTest,
     StrictModeRefusesMissingRetentionOrMissingReaderBeforeReadiness) {
  constexpr std::int64_t kTruncatedEndOffset = 2;
  auto engine = core();
  PartitionReplayCoordinator missing_reader_replay(
      assignment(), identity(), std::move(engine),
      kFixtureInputCapacity, kFixtureMaximumDistinctCommands,
      ExecutionTimePolicy::kEnforceMonotonic);
  RetainedRecoveryConsumer consumer;
  consumer.set_offset_range({.earliest_retained_offset = 0, .end_offset = 0,
                             .committed_offset = 0});
  RecordingAtomicPublisher publisher;
  MatchingPartitionRuntimeDriver missing_reader_driver(
      consumer, missing_reader_replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options(), nullptr);

  EXPECT_FALSE(missing_reader_driver.start(kNoShutdownRequested));
  EXPECT_EQ(missing_reader_driver.failure_reason(), "MATCHING_STRICT_TIME_READER_MISSING");

  auto retention_engine = core();
  PartitionReplayCoordinator retention_replay(
      assignment(), identity(), std::move(retention_engine),
      kFixtureInputCapacity, kFixtureMaximumDistinctCommands,
      ExecutionTimePolicy::kEnforceMonotonic);
  StubEventHistoryReader truncated_history(
      {.earliest_retained_offset = 1, .end_offset = kTruncatedEndOffset,
       .committed_records = {}});
  MatchingPartitionRuntimeDriver truncated_driver(
      consumer, retention_replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options(), &truncated_history);

  EXPECT_FALSE(truncated_driver.start(kNoShutdownRequested));
  EXPECT_EQ(truncated_driver.failure_reason(),
            "MATCHING_STRICT_TIME_HISTORY_RETENTION_INSUFFICIENT");
}

} // namespace
} // namespace simplematch::matching
