#include "simplematch/matching/runtime/matching_partition_runtime_driver.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iomanip>
#include <ios>
#include <memory>
#include <optional>
#include <random>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#include "common_v2.pb.h"
#include "matching_runtime_v1.pb.h"
#include "simplematch/matching/core/deterministic_matching_core.hpp"
#include "simplematch/matching/runtime/matching_event_encoder.hpp"
#include "simplematch/matching/runtime/matching_event_publisher.hpp"
#include "simplematch/matching/runtime/matching_runtime_supervisor.hpp"
#include "simplematch/matching/runtime/partition_ownership_permit.hpp"
#include "simplematch/matching/runtime/partition_replay_coordinator.hpp"

namespace simplematch::matching {
namespace {

constexpr std::string_view kArtifactIdentity =
    "2026-08-11:7cd06c51691bcde248e606ed1adfaddc4bd10ece582a6803fd2f04155a032943";
constexpr std::string_view kImageDigest =
    "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
constexpr auto kFixtureMaximumRestingOrdersPerInstrument = 8;
constexpr auto kFixtureOutputCapacity = 32;
constexpr auto kFixtureMaximumDistinctCommands = 32;
constexpr auto kFixtureMaximumPendingPublications = 64;
constexpr auto kFixtureExpectedPartitionCount = 15;
constexpr auto kFixtureQuantityShares = 100;
constexpr auto kFixtureLimitPriceUnits = 1'000'000;
constexpr auto kUuidSerialHexWidth = 12;
constexpr auto kOrderIdSerialBase = 0x100000;
constexpr auto kAccountIdSerialBase = 0x200000;

DirectKafkaPartitionAssignment assignment() {
  return {.topic = "matching.commands", .partition = 0};
}

PinnedMatchingIdentity identity() {
  return {.artifact_identity = std::string(kArtifactIdentity),
          .trading_session_id = "2026-08-11-regular",
          .routing_algorithm_version = "stable-least-loaded-v1",
          .matching_image_digest = std::string(kImageDigest),
          .command_schema_version = 1,
          .event_schema_version = 1,
          .event_identity_version = 1};
}

std::shared_ptr<LeaseFencedPartitionOwnershipPermit> ready_permit() {
  auto permit = std::make_shared<LeaseFencedPartitionOwnershipPermit>(
      PartitionOwnershipIdentity{.partition_id = 0,
                                 .holder_identity = "matching-0:pod-uid-123",
                                 .trading_session_id = "2026-08-11-regular"},
      std::chrono::seconds(5));
  EXPECT_TRUE(permit->confirm_renewal(
      PartitionOwnershipIdentity{0, "matching-0:pod-uid-123", "2026-08-11-regular"},
      std::chrono::steady_clock::time_point{}));
  return permit;
}

// The deadline is observed by the runtime's writer thread as well as the
// driver; an atomic fake avoids wall-clock sleeps and scheduler assumptions.
class DriverTestLeaseClock final : public LeaseMonotonicClock {
 public:
  void advance(std::chrono::steady_clock::duration duration) noexcept {
    nanoseconds_.fetch_add(
        std::chrono::duration_cast<std::chrono::nanoseconds>(duration).count(),
        std::memory_order_relaxed);
  }

  [[nodiscard]] std::optional<std::chrono::steady_clock::time_point> now()
      const noexcept override {
    return std::chrono::steady_clock::time_point{
        std::chrono::nanoseconds{nanoseconds_.load(std::memory_order_relaxed)}};
  }

 private:
  std::atomic<std::int64_t> nanoseconds_{};
};

std::unique_ptr<DeterministicMatchingCore> core() {
  return std::make_unique<DeterministicMatchingCore>(
      std::vector<CoreInstrument>{
          CoreInstrument::create("XTAI", "2330").value()},
      kFixtureMaximumRestingOrdersPerInstrument, 0);
}

PartitionReplayCoordinator coordinator() {
  return {assignment(),
          identity(),
          ready_permit(),
          core(),
          4,
          kFixtureOutputCapacity,
          kFixtureMaximumDistinctCommands,
          kFixtureMaximumPendingPublications};
}

// Injects a Coordinator-owned failure on the Driver's output-drain call,
// without failing the independent Supervisor or crossing thread ownership.
class FailingDrainPermit final : public PartitionOwnershipPermit {
 public:
  FailingDrainPermit() : driver_thread_(std::this_thread::get_id()) {}

  [[nodiscard]] std::int32_t partition_id() const override { return 0; }

  [[nodiscard]] bool allows_processing() const override {
    if (std::this_thread::get_id() == driver_thread_ && armed_) {
      // This input stays pending until its publication is acknowledged.
      // Disarm before status(), which rechecks this permit for commit status.
      armed_ = false;
      if (coordinator_->status().pending_input_count != 0) {
        coordinator_->record_runtime_failure("MATCHING_TEST_DRAIN_FAILURE");
      } else {
        armed_ = true;
      }
    }
    return true;
  }

  [[nodiscard]] PartitionOwnershipStatus status() const override {
    return {.state = PartitionOwnershipState::kPermitted,
            .reason = "TEST_PERMITTED"};
  }

  void arm(PartitionReplayCoordinator& value) {
    coordinator_ = &value;
    armed_ = true;
  }

 private:
  std::thread::id driver_thread_;
  PartitionReplayCoordinator* coordinator_{};
  mutable bool armed_{};
};

RuntimeSupervisorOptions sanitizer_tolerant_supervisor_options() {
  RuntimeSupervisorOptions options;
  options.startup_timeout = std::chrono::seconds(10);
  options.output_drain_timeout = std::chrono::seconds(10);
  return options;
}

simplematch::matching::runtime::v1::MatchingCommand base_command(std::string_view command_id) {
  simplematch::matching::runtime::v1::MatchingCommand command;
  auto *header = command.mutable_header();
  header->set_schema_version(1);
  header->set_command_id(std::string(command_id));
  header->set_trading_session_id("2026-08-11-regular");
  header->set_partition_id(0);
  header->mutable_artifact_identity()->set_trading_day("2026-08-11");
  header->mutable_artifact_identity()->set_content_sha256(
      "7cd06c51691bcde248e606ed1adfaddc4bd10ece582a6803fd2f04155a032943");
  header->set_routing_algorithm_version("stable-least-loaded-v1");
  return command;
}

AssignedCommandRecord open_record(std::int64_t offset) {
  auto command = base_command("0198a001-0000-7000-8000-000000000001");
  command.mutable_open_barrier()->set_expected_partition_count(
      kFixtureExpectedPartitionCount);
  command.mutable_open_barrier()->set_event_schema_version(1);
  command.mutable_open_barrier()->set_event_identity_version(1);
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
  order->set_side(simplematch::common::v2::SIDE_SELL);
  order->set_quantity_shares(kFixtureQuantityShares);
  order->set_limit_price_units(kFixtureLimitPriceUnits);
  order->set_order_type(simplematch::common::v2::ORDER_TYPE_LIMIT);
  order->set_time_in_force(simplematch::common::v2::TIME_IN_FORCE_ROD);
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
    simplematch::common::v2::Side side, std::int64_t quantity = 100,
    simplematch::common::v2::TimeInForce time_in_force =
        simplematch::common::v2::TIME_IN_FORCE_ROD) {
  auto command = base_command(indexed_uuid(command_index));
  auto *order = command.mutable_new_order();
  order->set_order_id(indexed_uuid(kOrderIdSerialBase + command_index));
  order->set_account_id(
      indexed_uuid(kAccountIdSerialBase + (command_index / 2)));
  order->mutable_instrument()->set_venue_mic("XTAI");
  order->mutable_instrument()->set_symbol("2330");
  order->set_side(side);
  order->set_quantity_shares(quantity);
  order->set_limit_price_units(kFixtureLimitPriceUnits);
  order->set_order_type(simplematch::common::v2::ORDER_TYPE_LIMIT);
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
  order->set_side(simplematch::common::v2::SIDE_SELL);
  order->set_quantity_shares(kFixtureQuantityShares);
  order->set_limit_price_units(kFixtureLimitPriceUnits);
  order->set_order_type(simplematch::common::v2::ORDER_TYPE_LIMIT);
  order->set_time_in_force(simplematch::common::v2::TIME_IN_FORCE_ROD);
  return {.assignment = assignment(),
          .offset = offset,
          .key = command.header().command_id(),
          .value = command.SerializeAsString()};
}

class RecordingConsumer final : public DirectPartitionKafkaConsumer {
public:
  void assign(const DirectKafkaPartitionAssignment &value) override {
    assigned = value;
  }

  std::optional<AssignedCommandRecord> poll() override {
    if (records.empty()) {
      return std::nullopt;
    }
    AssignedCommandRecord record = std::move(records.front());
    records.pop_front();
    return record;
  }

  void commit_synchronously(std::int64_t next_offset) override {
    ++commit_calls;
    committed_offsets.push_back(next_offset);
    if (throw_on_commit_call.has_value() && commit_calls == *throw_on_commit_call) {
      throw std::runtime_error("simulated commit acknowledgement loss");
    }
  }

  std::deque<AssignedCommandRecord> records;
  std::optional<DirectKafkaPartitionAssignment> assigned;
  std::vector<std::int64_t> committed_offsets;
  std::size_t commit_calls{};
  std::optional<std::size_t> throw_on_commit_call;
};

class RecordingPublisher final : public MatchingEventPublisher {
public:
  bool publish(const MatchingEventRecord &record) override {
    ++publish_attempts;
    if (failed_attempts_remaining != 0) {
      --failed_attempts_remaining;
      return false;
    }
    if (!available) {
      return false;
    }
    records.push_back(record);
    if (on_persisted) {
      on_persisted(record);
    }
    return true;
  }

  bool available{true};
  std::size_t publish_attempts{};
  std::size_t failed_attempts_remaining{};
  std::vector<MatchingEventRecord> records;
  std::function<void(const MatchingEventRecord&)> on_persisted;
};

class AsyncRecordingPublisher final : public MatchingEventPublisher {
 public:
  bool publish(const MatchingEventRecord& /*record*/) override { return false; }

  [[nodiscard]] bool supports_async() const noexcept override { return true; }

  void service() override {
    ++service_calls;
    if (on_service) {
      on_service();
    }
  }

  MatchingPublicationSubmitResult submit_async(
      const MatchingEventRecord &record, std::uint64_t publication_id) override {
    submissions.push_back({publication_id, record});
    return available ? MatchingPublicationSubmitResult::kSubmitted
                     : MatchingPublicationSubmitResult::kUnavailable;
  }

  std::optional<MatchingPublicationCompletion> next_completion() override {
    if (completions.empty()) {
      return std::nullopt;
    }
    auto completion = completions.front();
    completions.pop_front();
    return completion;
  }

  struct Submission {
    std::uint64_t publication_id;
    MatchingEventRecord record;
  };

  bool available{true};
  std::size_t service_calls{};
  std::function<void()> on_service;
  std::vector<Submission> submissions;
  std::deque<MatchingPublicationCompletion> completions;
};

class RetainedRecoveryConsumer final : public DirectPartitionKafkaConsumer {
public:
 void assign(const DirectKafkaPartitionAssignment& value) override {
   calls.emplace_back("assign");
   assigned = value;
 }

 std::optional<AssignedCommandRecord> poll() override {
   calls.emplace_back("poll");
   if (next_live_offset.has_value()) {
     for (const auto& record : retained) {
       if (record.offset == *next_live_offset) {
         ++*next_live_offset;
         return record;
       }
     }
   }
   return std::nullopt;
 }

  void commit_synchronously(std::int64_t next_offset) override {
    calls.push_back("commit:" + std::to_string(next_offset));
    committed_offsets.push_back(next_offset);
  }

  DirectKafkaPartitionOffsets offsets() override {
    calls.emplace_back("offsets");
    if (on_offsets) {
      on_offsets();
    }
    return offset_range;
  }

  std::vector<AssignedCommandRecord> read_retained_batch(
      std::int64_t first_offset,
      std::int64_t end_offset,
      std::size_t maximum_records) override {
    ++read_batch_calls;
    maximum_requested_batch_size = std::max(maximum_requested_batch_size, maximum_records);
    calls.push_back("read:" + std::to_string(first_offset) + ":" +
                    std::to_string(end_offset) + ":" +
                    std::to_string(maximum_records));
    if (throw_on_read) {
      throw std::runtime_error("retained read failed");
    }
    std::vector<AssignedCommandRecord> batch;
    for (const auto &record : retained) {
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
    calls.push_back("seek:" + std::to_string(next_offset));
    seek_offsets.push_back(next_offset);
    if (throw_on_seek) {
      throw std::runtime_error("recovery seek failed");
    }
    next_live_offset = next_offset;
  }

  DirectKafkaPartitionOffsets offset_range{
      .earliest_retained_offset = 10, .end_offset = 12, .committed_offset = 12};
  std::vector<AssignedCommandRecord> retained;
  std::optional<DirectKafkaPartitionAssignment> assigned;
  std::vector<std::int64_t> committed_offsets;
  std::vector<std::int64_t> seek_offsets;
  std::size_t read_batch_calls{};
  std::size_t maximum_requested_batch_size{};
  std::vector<std::string> calls;
  std::function<void()> on_offsets;
  bool throw_on_read{};
  bool throw_on_seek{};
  std::optional<std::int64_t> next_live_offset;
};

class ScopedRecoveryBaseline final {
 public:
  ScopedRecoveryBaseline() {
    constexpr auto kRecoveryDirectoryCreationAttempts = 32;
    const auto prefix = std::to_string(
        std::chrono::steady_clock::now().time_since_epoch().count());
    for (int attempt = 0; attempt < kRecoveryDirectoryCreationAttempts;
         ++attempt) {
      auto candidate = std::filesystem::temp_directory_path() /
                       ("simplematch-driver-recovery-" + prefix + "-" +
                        std::to_string(attempt));
      if (std::filesystem::create_directory(candidate)) {
        directory_ = std::move(candidate);
        return;
      }
    }
    throw std::runtime_error(
        "cannot create isolated driver recovery directory");
  }

  ScopedRecoveryBaseline(const ScopedRecoveryBaseline&) = delete;
  ScopedRecoveryBaseline& operator=(const ScopedRecoveryBaseline&) = delete;

  ~ScopedRecoveryBaseline() {
    std::error_code error;
    std::filesystem::remove_all(directory_, error);
  }

  [[nodiscard]] std::filesystem::path path() const {
    return directory_ / "baseline.json";
  }

 private:
  std::filesystem::path directory_;
};

TEST(MatchingPartitionRuntimeDriverTest, DrainsPendingPublicationBeforePollingAnotherCommand) {
  auto replay = coordinator();
  RecordingConsumer consumer;
  consumer.records.push_back(open_record(10));
  consumer.records.push_back(order_record(11));
  consumer.records.push_back(order_record(12));
  RecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  publisher.available = false;
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kPublicationUnavailable);
  EXPECT_EQ(consumer.records.size(), 1U);

  publisher.available = true;
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  EXPECT_EQ(consumer.records.size(), 0U);
}

TEST(MatchingPartitionRuntimeDriverTest, PublishesBeforeCommittingAnInputOffset) {
  auto replay = coordinator();
  RecordingConsumer consumer;
  consumer.records.push_back(open_record(10));
  consumer.records.push_back(order_record(11));
  RecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(consumer.committed_offsets, std::vector<std::int64_t>{11});

  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(publisher.records.size(), 1U);
  EXPECT_EQ(publisher.records.front().source_input_offset, 11);
  EXPECT_EQ(consumer.committed_offsets, (std::vector<std::int64_t>{11, 12}));
}

TEST(MatchingPartitionRuntimeDriverTest, LeavesPublicationAndCommitPendingWhenPublisherFails) {
  auto replay = coordinator();
  RecordingConsumer consumer;
  consumer.records.push_back(open_record(10));
  consumer.records.push_back(order_record(11));
  RecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  publisher.available = false;
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kPublicationUnavailable);
  EXPECT_EQ(consumer.committed_offsets, std::vector<std::int64_t>{11});

  publisher.available = true;
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  EXPECT_EQ(consumer.committed_offsets, (std::vector<std::int64_t>{11, 12}));
}

TEST(MatchingPartitionRuntimeDriverTest,
     CoordinatorDrainFailureIsTerminalInTheSameDriverStep) {
  auto permit = std::make_shared<FailingDrainPermit>();
  PartitionReplayCoordinator replay(
      assignment(), identity(), permit, core(), 4, kFixtureOutputCapacity,
      kFixtureMaximumDistinctCommands, kFixtureMaximumPendingPublications);
  RecordingConsumer consumer;
  consumer.records.push_back(open_record(10));
  consumer.records.push_back(order_record(11));
  RecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(consumer.committed_offsets, std::vector<std::int64_t>{11});

  permit->arm(replay);
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kFailedClosed);
  EXPECT_EQ(replay.status().state, PartitionSessionState::kFailedClosed);
  EXPECT_EQ(replay.status().reason, "MATCHING_TEST_DRAIN_FAILURE");
  EXPECT_TRUE(publisher.records.empty());
  EXPECT_EQ(consumer.committed_offsets, std::vector<std::int64_t>{11});
}

TEST(MatchingPartitionRuntimeDriverTest,
     PublisherExceptionRetainsUncommittedEventForDeterministicKafkaReplay) {
  struct ThrowingPublisher final : MatchingEventPublisher {
    bool publish(const MatchingEventRecord& record) override {
      attempted = record;
      throw std::runtime_error("simulated publication exception");
    }

    std::optional<MatchingEventRecord> attempted;
  };

  auto original_core = core();
  const auto* original_core_view = original_core.get();
  PartitionReplayCoordinator original(
      assignment(), identity(), ready_permit(), std::move(original_core), 4,
      kFixtureOutputCapacity, kFixtureMaximumDistinctCommands,
      kFixtureMaximumPendingPublications);
  RecordingConsumer consumer;
  consumer.records.push_back(open_record(10));
  consumer.records.push_back(order_record(11));
  ThrowingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, original, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(consumer.committed_offsets, std::vector<std::int64_t>{11});

  // The exception is from the publication adapter after Core processing, not
  // Core mutation.
  EXPECT_THROW(static_cast<void>(driver.run_once()), std::runtime_error);
  ASSERT_TRUE(publisher.attempted.has_value());
  EXPECT_EQ(consumer.committed_offsets, std::vector<std::int64_t>{11});
  EXPECT_EQ(original.status().pending_input_count, 1U);
  EXPECT_EQ(original.status().pending_publication_count, 1U);
  EXPECT_EQ(original_core_view->resting_order_count(
                CoreInstrument::create("XTAI", "2330").value()),
            1U);
  const auto original_checksum =
      original_core_view->deterministic_state_checksum();

  auto replay_core = core();
  const auto* replay_core_view = replay_core.get();
  PartitionReplayCoordinator restarted(
      assignment(), identity(), ready_permit(), std::move(replay_core), 4,
      kFixtureOutputCapacity, kFixtureMaximumDistinctCommands,
      kFixtureMaximumPendingPublications);
  const std::vector<AssignedCommandRecord> retained{open_record(10)};
  ASSERT_EQ(restarted.recover(
                PartitionBaselineMetadata{assignment(), identity(), 10, 10}, 10,
                retained),
            PartitionReplayResult::kRecovered);
  ASSERT_EQ(restarted.ingest(order_record(11)),
            PartitionReplayResult::kAccepted);
  const auto replayed = restarted.next_unacknowledged_publication();
  ASSERT_TRUE(replayed.has_value());
  EXPECT_EQ(replayed->key, publisher.attempted->key);
  EXPECT_EQ(replayed->value, publisher.attempted->value);
  EXPECT_EQ(replayed->source_input_offset,
            publisher.attempted->source_input_offset);
  EXPECT_EQ(replay_core_view->deterministic_state_checksum(),
            original_checksum);
}

TEST(MatchingPartitionRuntimeDriverTest, CommitsOnlyAfterAsyncDeliveryReport) {
  auto replay = coordinator();
  RecordingConsumer consumer;
  consumer.records.push_back(open_record(10));
  consumer.records.push_back(order_record(11));
  AsyncRecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(publisher.submissions.size(), 1U);
  EXPECT_EQ(consumer.committed_offsets, std::vector<std::int64_t>{11});

  publisher.completions.push_back(
      {publisher.submissions.front().publication_id, MatchingPublicationDelivery::kPersisted});
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  EXPECT_EQ(consumer.committed_offsets, (std::vector<std::int64_t>{11, 12}));
}

TEST(MatchingPartitionRuntimeDriverTest,
     CommitsMultiOutputInputAndDuplicateSuccessorOnlyAfterAllAcks) {
  auto replay = coordinator();
  RecordingConsumer consumer;
  consumer.records.push_back(open_record(10));
  consumer.records.push_back(order_record(11));
  const auto taker =
      matched_order_record(12, 4, simplematch::common::v2::SIDE_BUY, 150,
                           simplematch::common::v2::TIME_IN_FORCE_IOC);
  consumer.records.push_back(taker);
  auto duplicate = taker;
  duplicate.offset = 13;
  consumer.records.push_back(duplicate);
  AsyncRecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(publisher.submissions.size(), 1U);
  ASSERT_EQ(consumer.committed_offsets, std::vector<std::int64_t>{11});

  publisher.completions.push_back({publisher.submissions.front().publication_id,
                                   MatchingPublicationDelivery::kPersisted});
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(publisher.submissions.size(), 3U);
  ASSERT_EQ(consumer.committed_offsets, (std::vector<std::int64_t>{11, 12}));

  // The IOC trades 100 shares and cancels its remaining 50 shares.
  EXPECT_EQ(publisher.submissions[1].record.source_input_offset, 12);
  EXPECT_EQ(publisher.submissions[1].record.output_index, 0);
  EXPECT_EQ(publisher.submissions[2].record.source_input_offset, 12);
  EXPECT_EQ(publisher.submissions[2].record.output_index, 1);
  simplematch::matching::runtime::v1::MatchingEvent trade;
  simplematch::matching::runtime::v1::MatchingEvent cancellation;
  ASSERT_TRUE(trade.ParseFromString(publisher.submissions[1].record.value));
  ASSERT_TRUE(
      cancellation.ParseFromString(publisher.submissions[2].record.value));
  EXPECT_TRUE(trade.has_trade_executed());
  EXPECT_TRUE(cancellation.has_order_cancelled());
  ASSERT_NE(publisher.submissions[1].publication_id,
            publisher.submissions[2].publication_id);

  publisher.completions.push_back({publisher.submissions[2].publication_id,
                                   MatchingPublicationDelivery::kPersisted});
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  EXPECT_TRUE(consumer.records.empty());
  EXPECT_EQ(publisher.submissions.size(), 3U);
  EXPECT_EQ(consumer.committed_offsets, (std::vector<std::int64_t>{11, 12}));

  publisher.completions.push_back({publisher.submissions[1].publication_id,
                                   MatchingPublicationDelivery::kPersisted});
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  EXPECT_EQ(publisher.submissions.size(), 3U);
  EXPECT_EQ(consumer.committed_offsets,
            (std::vector<std::int64_t>{11, 12, 14}));
}

TEST(MatchingPartitionRuntimeDriverTest,
     ResumesContiguousIngressAfterInputBackpressure) {
  auto replay = coordinator();
  RecordingConsumer consumer;
  consumer.records.push_back(open_record(10));
  for (std::int64_t offset = 11; offset <= 16; ++offset) {
    consumer.records.push_back(matched_order_record(
        offset, static_cast<std::uint64_t>(offset),
        offset % 2 == 0 ? simplematch::common::v2::SIDE_BUY
                        : simplematch::common::v2::SIDE_SELL));
  }
  AsyncRecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  for (int step = 0; step < 5; ++step) {
    ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  }
  ASSERT_EQ(publisher.submissions.size(), 4U);
  ASSERT_EQ(consumer.committed_offsets, std::vector<std::int64_t>{11});
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kBackpressured);
  const auto remaining = consumer.records.size();

  // An ACK beyond the first outstanding input cannot free a contiguous slot.
  publisher.completions.push_back({publisher.submissions[3].publication_id,
                                   MatchingPublicationDelivery::kPersisted});
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kBackpressured);
  EXPECT_EQ(consumer.records.size(), remaining);
  EXPECT_EQ(publisher.submissions.size(), 4U);
  EXPECT_EQ(consumer.committed_offsets, std::vector<std::int64_t>{11});

  for (std::size_t index = 0; index < 3; ++index) {
    publisher.completions.push_back(
        {publisher.submissions[index].publication_id,
         MatchingPublicationDelivery::kPersisted});
  }
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(publisher.submissions.size(), 5U);
  EXPECT_EQ(publisher.submissions.back().record.source_input_offset, 15);
  EXPECT_EQ(consumer.committed_offsets, (std::vector<std::int64_t>{11, 15}));
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(publisher.submissions.size(), 6U);
  for (std::size_t index = 0; index < publisher.submissions.size(); ++index) {
    EXPECT_EQ(publisher.submissions[index].record.source_input_offset,
              static_cast<std::int64_t>(index) + 11);
    EXPECT_EQ(publisher.submissions[index].record.output_index, 0);
  }
  EXPECT_TRUE(consumer.records.empty());
  EXPECT_EQ(consumer.committed_offsets, (std::vector<std::int64_t>{11, 15}));
  publisher.completions.push_back({publisher.submissions[4].publication_id,
                                   MatchingPublicationDelivery::kPersisted});
  publisher.completions.push_back({publisher.submissions[5].publication_id,
                                   MatchingPublicationDelivery::kPersisted});
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  EXPECT_EQ(consumer.committed_offsets,
            (std::vector<std::int64_t>{11, 15, 17}));
  EXPECT_TRUE(driver.shutdown(std::chrono::seconds(1)));
}

TEST(MatchingPartitionRuntimeDriverTest,
     ResumesContiguousIngressAfterPublicationBackpressure) {
  auto matching_core = core();
  const auto publication_capacity = matching_core->maximum_output_events();
  PartitionReplayCoordinator replay(
      assignment(), identity(), ready_permit(), std::move(matching_core), 4,
      kFixtureOutputCapacity, kFixtureMaximumDistinctCommands,
      publication_capacity);
  RecordingConsumer consumer;
  consumer.records.push_back(open_record(10));
  consumer.records.push_back(order_record(11));
  consumer.records.push_back(
      matched_order_record(12, 4, simplematch::common::v2::SIDE_BUY));
  consumer.records.push_back(
      matched_order_record(13, 5, simplematch::common::v2::SIDE_SELL));
  AsyncRecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(publisher.submissions.size(), 1U);
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kBackpressured);
  const auto remaining = consumer.records.size();
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kBackpressured);
  EXPECT_EQ(consumer.records.size(), remaining);
  EXPECT_EQ(publisher.submissions.size(), 1U);
  EXPECT_EQ(consumer.committed_offsets, std::vector<std::int64_t>{11});

  publisher.completions.push_back({publisher.submissions.front().publication_id,
                                   MatchingPublicationDelivery::kPersisted});
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(publisher.submissions.size(), 2U);
  EXPECT_EQ(publisher.submissions.back().record.source_input_offset, 12);
  EXPECT_EQ(consumer.committed_offsets, (std::vector<std::int64_t>{11, 12}));
  publisher.completions.push_back({publisher.submissions.back().publication_id,
                                   MatchingPublicationDelivery::kPersisted});
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(publisher.submissions.size(), 3U);
  EXPECT_EQ(publisher.submissions.back().record.source_input_offset, 13);
  EXPECT_EQ(consumer.committed_offsets,
            (std::vector<std::int64_t>{11, 12, 13}));
  publisher.completions.push_back({publisher.submissions.back().publication_id,
                                   MatchingPublicationDelivery::kPersisted});
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  EXPECT_EQ(consumer.committed_offsets,
            (std::vector<std::int64_t>{11, 12, 13, 14}));
}

TEST(MatchingPartitionRuntimeDriverTest,
     FencedOwnerCannotAdmitBackpressuredRecord) {
  auto permit = ready_permit();
  PartitionReplayCoordinator replay(
      assignment(), identity(), permit, core(), 2, kFixtureOutputCapacity,
      kFixtureMaximumDistinctCommands, kFixtureMaximumPendingPublications);
  RecordingConsumer consumer;
  consumer.records.push_back(open_record(10));
  consumer.records.push_back(order_record(11));
  consumer.records.push_back(
      matched_order_record(12, 4, simplematch::common::v2::SIDE_BUY));
  consumer.records.push_back(
      matched_order_record(13, 5, simplematch::common::v2::SIDE_SELL));
  consumer.records.push_back(
      matched_order_record(14, 6, simplematch::common::v2::SIDE_BUY));
  AsyncRecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  for (int step = 0; step < 3; ++step) {
    ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  }
  ASSERT_EQ(publisher.submissions.size(), 2U);
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kBackpressured);
  const auto remaining = consumer.records.size();
  ASSERT_FALSE(permit->confirm_renewal(
      PartitionOwnershipIdentity{0, "replacement-pod", "2026-08-11-regular"},
      {}));
  for (const auto& submission : publisher.submissions) {
    publisher.completions.push_back(
        {submission.publication_id, MatchingPublicationDelivery::kPersisted});
  }
  const auto result = driver.run_once();
  EXPECT_TRUE(result == MatchingPartitionDriverStep::kOwnershipDenied ||
              result == MatchingPartitionDriverStep::kFailedClosed);
  EXPECT_EQ(consumer.records.size(), remaining);
  EXPECT_EQ(publisher.submissions.size(), 2U);
  EXPECT_EQ(consumer.committed_offsets, std::vector<std::int64_t>{11});
}

TEST(MatchingPartitionRuntimeDriverTest,
     FatalAsyncDeliveryStopsBackpressuredIngress) {
  PartitionReplayCoordinator replay(assignment(), identity(), ready_permit(),
                                    core(), 2, kFixtureOutputCapacity,
                                    kFixtureMaximumDistinctCommands,
                                    kFixtureMaximumPendingPublications);
  RecordingConsumer consumer;
  consumer.records.push_back(open_record(10));
  consumer.records.push_back(order_record(11));
  consumer.records.push_back(
      matched_order_record(12, 4, simplematch::common::v2::SIDE_BUY));
  consumer.records.push_back(
      matched_order_record(13, 5, simplematch::common::v2::SIDE_SELL));
  consumer.records.push_back(
      matched_order_record(14, 6, simplematch::common::v2::SIDE_BUY));
  AsyncRecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  for (int step = 0; step < 3; ++step) {
    ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  }
  ASSERT_EQ(publisher.submissions.size(), 2U);
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kBackpressured);
  const auto remaining = consumer.records.size();
  publisher.completions.push_back({publisher.submissions.front().publication_id,
                                   MatchingPublicationDelivery::kFatal});
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kFailedClosed);
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kFailedClosed);
  EXPECT_EQ(consumer.records.size(), remaining);
  EXPECT_EQ(publisher.submissions.size(), 2U);
  EXPECT_EQ(consumer.committed_offsets, std::vector<std::int64_t>{11});
}

TEST(MatchingPartitionRuntimeDriverTest,
     FatalAsyncDeliveryStopsLaterIngestSubmissionAndCommit) {
  auto replay = coordinator();
  RecordingConsumer consumer;
  consumer.records.push_back(open_record(10));
  consumer.records.push_back(order_record(11));
  consumer.records.push_back(
      matched_order_record(12, 4, simplematch::common::v2::SIDE_BUY));
  AsyncRecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(publisher.submissions.size(), 1U);
  ASSERT_EQ(consumer.committed_offsets, std::vector<std::int64_t>{11});

  publisher.completions.push_back({publisher.submissions.front().publication_id,
                                   MatchingPublicationDelivery::kFatal});
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kFailedClosed);
  EXPECT_EQ(replay.status().state, PartitionSessionState::kFailedClosed);
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kFailedClosed);
  EXPECT_EQ(publisher.submissions.size(), 1U);
  EXPECT_EQ(consumer.records.size(), 1U);
  EXPECT_EQ(consumer.committed_offsets, std::vector<std::int64_t>{11});
}

TEST(MatchingPartitionRuntimeDriverTest, RetriesAmbiguousPublicationWithoutCommittingIt) {
  auto replay = coordinator();
  RecordingConsumer consumer;
  consumer.records.push_back(open_record(10));
  consumer.records.push_back(order_record(11));
  AsyncRecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(publisher.submissions.size(), 1U);
  const auto first_id = publisher.submissions.front().publication_id;
  publisher.completions.push_back({first_id, MatchingPublicationDelivery::kPossiblyPersisted});
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kBackpressured);
  EXPECT_EQ(consumer.committed_offsets, std::vector<std::int64_t>{11});
  ASSERT_EQ(publisher.submissions.size(), 2U);
  EXPECT_EQ(publisher.submissions.back().publication_id, first_id);
  const auto& original = publisher.submissions.front().record;
  const auto& retried = publisher.submissions.back().record;
  EXPECT_EQ(retried.key, original.key);
  EXPECT_EQ(retried.value, original.value);
  EXPECT_EQ(retried.partition_id, original.partition_id);
  EXPECT_EQ(retried.source_input_offset, original.source_input_offset);
  EXPECT_EQ(retried.output_index, original.output_index);

  publisher.completions.push_back(
      {first_id, MatchingPublicationDelivery::kPersisted});
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  EXPECT_EQ(publisher.submissions.size(), 2U);
  EXPECT_EQ(consumer.committed_offsets, (std::vector<std::int64_t>{11, 12}));
}

TEST(MatchingPartitionRuntimeDriverTest, DoesNotAcknowledgeAnOffsetWhenCommitAcknowledgementIsLost) {
  auto replay = coordinator();
  RecordingConsumer consumer;
  consumer.records.push_back(open_record(10));
  consumer.records.push_back(order_record(11));
  consumer.throw_on_commit_call = 2;
  AsyncRecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  publisher.completions.push_back(
      {publisher.submissions.front().publication_id, MatchingPublicationDelivery::kPersisted});

  EXPECT_THROW(static_cast<void>(driver.run_once()), std::runtime_error);
  ASSERT_TRUE(replay.next_commit_offset().has_value());
  EXPECT_EQ(*replay.next_commit_offset(), 12);
}

TEST(MatchingPartitionRuntimeDriverTest, DoesNotAssignWhenOwnershipIsNotConfirmed) {
  auto permit = ready_permit();
  EXPECT_FALSE(permit->confirm_renewal(
      PartitionOwnershipIdentity{0, "foreign-pod", "2026-08-11-regular"}, {}));
  auto replay = PartitionReplayCoordinator(
      assignment(), identity(), permit, core(), 4, kFixtureOutputCapacity,
      kFixtureMaximumDistinctCommands, kFixtureMaximumPendingPublications);
  RecordingConsumer consumer;
  RecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

  EXPECT_FALSE(driver.start());
  EXPECT_FALSE(consumer.assigned.has_value());
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kOwnershipDenied);
}

TEST(MatchingPartitionRuntimeDriverTest,
     ShutdownConsumesAcceptedEndMarkerBeforeReportingSuccess) {
  auto replay = coordinator();
  RecordingConsumer consumer;
  RecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(replay.ingest_for_threaded_writer(open_record(10)),
            PartitionReplayResult::kAccepted);
  ASSERT_EQ(replay.status().pending_input_count, 1U);
  ASSERT_EQ(replay.status().pending_publication_count, 0U);

  EXPECT_TRUE(driver.shutdown(std::chrono::seconds(5)));
  EXPECT_EQ(replay.status().state, PartitionSessionState::kOpen);
  EXPECT_EQ(replay.status().pending_input_count, 0U);
  EXPECT_TRUE(publisher.records.empty());
}

TEST(MatchingPartitionRuntimeDriverTest,
     ShutdownPublishesAcceptedCommandBeforeReportingSuccess) {
  auto replay = coordinator();
  RecordingConsumer consumer;
  consumer.records.push_back(open_record(10));
  RecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(replay.ingest_for_threaded_writer(order_record(11)),
            PartitionReplayResult::kAccepted);
  ASSERT_EQ(replay.status().pending_input_count, 1U);
  ASSERT_EQ(replay.status().pending_publication_count, 0U);

  EXPECT_TRUE(driver.shutdown(std::chrono::seconds(5)));
  EXPECT_EQ(replay.status().pending_input_count, 0U);
  ASSERT_EQ(publisher.records.size(), 1U);
  EXPECT_EQ(publisher.records.front().source_input_offset, 11);
  // Shutdown does not forge a Kafka offset commit from an in-memory EOI.
  EXPECT_EQ(consumer.committed_offsets, std::vector<std::int64_t>{11});
  EXPECT_EQ(replay.next_commit_offset(), std::optional<std::int64_t>{12});
}

TEST(MatchingPartitionRuntimeDriverTest,
     ShutdownRetriesTransientPublicationFailureBeforeDeadline) {
  auto replay = coordinator();
  RecordingConsumer consumer;
  consumer.records.push_back(open_record(10));
  RecordingPublisher publisher;
  publisher.failed_attempts_remaining = 1;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(consumer.committed_offsets, std::vector<std::int64_t>{11});
  ASSERT_EQ(replay.ingest_for_threaded_writer(order_record(11)),
            PartitionReplayResult::kAccepted);
  ASSERT_EQ(replay.status().pending_input_count, 1U);

  EXPECT_TRUE(driver.shutdown(std::chrono::seconds(5)));
  EXPECT_EQ(publisher.publish_attempts, 2U);
  ASSERT_EQ(publisher.records.size(), 1U);
  EXPECT_EQ(publisher.records.front().source_input_offset, 11);
  EXPECT_EQ(replay.status().pending_input_count, 0U);
  EXPECT_EQ(replay.status().pending_publication_count, 0U);
  EXPECT_EQ(consumer.committed_offsets, std::vector<std::int64_t>{11});
  EXPECT_EQ(replay.next_commit_offset(), std::optional<std::int64_t>{12});
}

TEST(MatchingPartitionRuntimeDriverTest,
     ShutdownDrainsDelayedAsyncAcknowledgementWithoutForgingCommit) {
  auto replay = coordinator();
  RecordingConsumer consumer;
  consumer.records.push_back(open_record(10));
  consumer.records.push_back(order_record(11));
  AsyncRecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(publisher.submissions.size(), 1U);
  ASSERT_EQ(consumer.committed_offsets, std::vector<std::int64_t>{11});

  const auto first_shutdown_service = publisher.service_calls;
  publisher.on_service = [&] {
    if (publisher.service_calls == first_shutdown_service + 3) {
      publisher.completions.push_back(
          {publisher.submissions.front().publication_id,
           MatchingPublicationDelivery::kPersisted});
    }
  };

  EXPECT_TRUE(driver.shutdown(std::chrono::seconds(5)));
  EXPECT_EQ(publisher.submissions.size(), 1U);
  EXPECT_EQ(replay.status().pending_input_count, 0U);
  EXPECT_EQ(replay.status().pending_publication_count, 0U);
  EXPECT_EQ(consumer.committed_offsets, std::vector<std::int64_t>{11});
  EXPECT_EQ(replay.next_commit_offset(), std::optional<std::int64_t>{12});
}

TEST(MatchingPartitionRuntimeDriverTest,
     ShutdownCannotCompleteWithoutAsyncAcknowledgement) {
  auto replay = coordinator();
  RecordingConsumer consumer;
  consumer.records.push_back(open_record(10));
  consumer.records.push_back(order_record(11));
  AsyncRecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(publisher.submissions.size(), 1U);
  ASSERT_EQ(consumer.committed_offsets, std::vector<std::int64_t>{11});

  EXPECT_FALSE(driver.shutdown(std::chrono::milliseconds(40)));
  EXPECT_EQ(replay.status().pending_input_count, 1U);
  EXPECT_EQ(replay.status().pending_publication_count, 1U);
  EXPECT_EQ(publisher.submissions.size(), 1U);
  EXPECT_EQ(consumer.committed_offsets, std::vector<std::int64_t>{11});
  EXPECT_FALSE(replay.next_commit_offset().has_value());
}

TEST(MatchingPartitionRuntimeDriverTest,
     ShutdownRejectsPermanentPublisherUnavailabilityAtDeadline) {
  auto replay = coordinator();
  RecordingConsumer consumer;
  consumer.records.push_back(open_record(10));
  consumer.records.push_back(order_record(11));
  RecordingPublisher publisher;
  publisher.available = false;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(driver.run_once(),
            MatchingPartitionDriverStep::kPublicationUnavailable);
  ASSERT_EQ(replay.status().pending_publication_count, 1U);

  EXPECT_FALSE(driver.shutdown(std::chrono::milliseconds(40)));
  EXPECT_TRUE(publisher.records.empty());
  EXPECT_EQ(replay.status().pending_input_count, 1U);
  EXPECT_EQ(replay.status().pending_publication_count, 1U);
  EXPECT_EQ(consumer.committed_offsets, std::vector<std::int64_t>{11});
  EXPECT_FALSE(replay.next_commit_offset().has_value());
}

TEST(MatchingPartitionRuntimeDriverTest,
     ShutdownFailsClosedWhenOwnershipIsRevokedDuringAsyncDrain) {
  auto permit = ready_permit();
  PartitionReplayCoordinator replay(
      assignment(), identity(), permit, core(), 4, kFixtureOutputCapacity,
      kFixtureMaximumDistinctCommands, kFixtureMaximumPendingPublications);
  RecordingConsumer consumer;
  consumer.records.push_back(open_record(10));
  consumer.records.push_back(order_record(11));
  AsyncRecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(publisher.submissions.size(), 1U);
  const auto first_shutdown_service = publisher.service_calls;
  publisher.on_service = [&] {
    if (publisher.service_calls == first_shutdown_service + 1) {
      EXPECT_FALSE(permit->confirm_renewal(
          PartitionOwnershipIdentity{0, "replacement-pod",
                                     "2026-08-11-regular"},
          {}));
    }
  };

  EXPECT_FALSE(driver.shutdown(std::chrono::milliseconds(100)));
  EXPECT_EQ(permit->status().state, PartitionOwnershipState::kSelfFenced);
  EXPECT_EQ(replay.status().pending_publication_count, 1U);
  EXPECT_EQ(publisher.submissions.size(), 1U);
  EXPECT_EQ(consumer.committed_offsets, std::vector<std::int64_t>{11});
}

TEST(MatchingPartitionRuntimeDriverTest,
     FiveSecondLeaseSelfFenceRejectsNewWorkAfterAsyncPublicationSubmission) {
  using namespace std::chrono_literals;

  DriverTestLeaseClock clock;
  const PartitionOwnershipIdentity owner{
      .partition_id = 0,
      .holder_identity = "matching-0:pod-uid-123",
      .trading_session_id = "2026-08-11-regular"};
  auto permit =
      std::make_shared<LeaseFencedPartitionOwnershipPermit>(owner, 5s, clock);
  ASSERT_TRUE(permit->confirm_renewal(owner, {}));
  PartitionReplayCoordinator replay(
      assignment(), identity(), permit, core(), 4, kFixtureOutputCapacity,
      kFixtureMaximumDistinctCommands, kFixtureMaximumPendingPublications);
  RecordingConsumer consumer;
  consumer.records.push_back(open_record(10));
  consumer.records.push_back(order_record(11));
  consumer.records.push_back(
      matched_order_record(12, 4, simplematch::common::v2::SIDE_BUY));
  AsyncRecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(publisher.submissions.size(), 1U);
  ASSERT_EQ(consumer.records.size(), 1U);
  ASSERT_EQ(replay.status().pending_publication_count, 1U);
  ASSERT_EQ(consumer.committed_offsets, std::vector<std::int64_t>{11});

  // The record was already submitted while the Lease was valid. No local
  // decision can withdraw it from a Kafka client after the permit expires.
  const auto submitted_id = publisher.submissions.front().publication_id;
  clock.advance(5s);
  ASSERT_FALSE(permit->allows_processing());
  EXPECT_EQ(permit->status().state, PartitionOwnershipState::kSelfFenced);
  EXPECT_EQ(permit->status().reason, "LEASE_RENEWAL_UNCONFIRMED");
  EXPECT_FALSE(permit->try_begin_external_admission().has_value());
  EXPECT_FALSE(permit->confirm_renewal(owner, {}));

  // A late, possibly unserviced completion must not result in another local
  // publication or commit. This does not prove Kafka retracted the old frame.
  publisher.completions.push_back(
      {submitted_id, MatchingPublicationDelivery::kPersisted});
  const auto result = driver.run_once();
  EXPECT_TRUE(result == MatchingPartitionDriverStep::kOwnershipDenied ||
              result == MatchingPartitionDriverStep::kFailedClosed);
  EXPECT_EQ(publisher.submissions.size(), 1U);
  EXPECT_EQ(consumer.records.size(), 1U);
  EXPECT_EQ(replay.status().pending_publication_count, 1U);
  EXPECT_EQ(consumer.committed_offsets, std::vector<std::int64_t>{11});
  EXPECT_FALSE(replay.next_commit_offset().has_value());
}

TEST(MatchingPartitionRuntimeDriverTest,
     ShutdownDoesNotPublishAfterCoordinatorFailsClosed) {
  auto replay = coordinator();
  RecordingConsumer consumer;
  consumer.records.push_back(open_record(10));
  RecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  ASSERT_EQ(replay.ingest_for_threaded_writer(order_record(11)),
            PartitionReplayResult::kAccepted);
  replay.record_runtime_failure("MATCHING_TEST_TERMINAL_FAILURE");

  EXPECT_FALSE(driver.shutdown(std::chrono::seconds(5)));
  EXPECT_EQ(replay.status().state, PartitionSessionState::kFailedClosed);
  EXPECT_TRUE(publisher.records.empty());
  EXPECT_EQ(consumer.committed_offsets, std::vector<std::int64_t>{11});
}

TEST(MatchingPartitionRuntimeDriverTest, PropagatesUnknownInstrumentFailureWithoutTeardownCrash) {
  auto replay = coordinator();
  RecordingConsumer consumer;
  consumer.records.push_back(open_record(10));
  consumer.records.push_back(unknown_instrument_order_record(11));
  RecordingPublisher publisher;
  auto options = sanitizer_tolerant_supervisor_options();
  options.output_drain_timeout = std::chrono::milliseconds(50);
  MatchingPartitionRuntimeDriver driver(consumer, replay, publisher, nullptr, options);

  ASSERT_TRUE(driver.start());
  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kFailedClosed);
  EXPECT_EQ(replay.status().state, PartitionSessionState::kFailedClosed);
  EXPECT_EQ(replay.status().reason, "MATCHING_CORE_REJECTED_COMMAND");
}

TEST(MatchingPartitionRuntimeDriverTest, ReplaysThePvcBaselineBeforeLivePolling) {
  const auto path =
      std::filesystem::temp_directory_path() / "simplematch-driver-baseline.json";
  std::filesystem::remove(path);
  PvcBaselineMetadataStore const store(path.string());
  store.save(PartitionBaselineMetadata{.assignment = assignment(),
                                       .identity = identity(),
                                       .open_barrier_offset = 10,
                                       .committed_offset = 11});

  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  consumer.retained = {open_record(10), order_record(11)};
  RecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start(&store));
  EXPECT_EQ(consumer.seek_offsets, std::vector<std::int64_t>{12});
  EXPECT_EQ(consumer.read_batch_calls, 1U);
  EXPECT_EQ(consumer.maximum_requested_batch_size, 4U);
  EXPECT_TRUE(publisher.records.empty());
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  EXPECT_TRUE(publisher.records.empty());
  std::filesystem::remove(path);
}

TEST(MatchingPartitionRuntimeDriverTest, ReplaysBaselineUsingBoundedKafkaBatches) {
  const auto path =
      std::filesystem::temp_directory_path() / "simplematch-driver-batched-baseline.json";
  std::filesystem::remove(path);
  PvcBaselineMetadataStore const store(path.string());
  store.save(PartitionBaselineMetadata{.assignment = assignment(),
                                       .identity = identity(),
                                       .open_barrier_offset = 10,
                                       .committed_offset = 14});

  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  consumer.offset_range = {
      .earliest_retained_offset = 10, .end_offset = 15, .committed_offset = 15};
  consumer.retained = {
      open_record(10), order_record(11), order_record(12), order_record(13), order_record(14)};
  RecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start(&store));
  EXPECT_EQ(consumer.read_batch_calls, 2U);
  EXPECT_EQ(consumer.maximum_requested_batch_size, 4U);
  EXPECT_EQ(consumer.seek_offsets, std::vector<std::int64_t>{15});
  EXPECT_TRUE(publisher.records.empty());
  std::filesystem::remove(path);
}

TEST(MatchingPartitionRuntimeDriverTest, ReplaysTheLocalFullDayEnvelopeInBoundedBatches) {
  constexpr std::size_t kCommandsPerLocalDay = 10'000;
  constexpr std::int64_t kOpenOffset = 10;
  const auto path =
      std::filesystem::temp_directory_path() / "simplematch-driver-local-full-day-baseline.json";
  std::filesystem::remove(path);
  PvcBaselineMetadataStore const store(path.string());
  store.save(PartitionBaselineMetadata{
      .assignment = assignment(),
      .identity = identity(),
      .open_barrier_offset = kOpenOffset,
      .committed_offset =
          kOpenOffset + static_cast<std::int64_t>(kCommandsPerLocalDay)});

  auto replay = PartitionReplayCoordinator(
      assignment(), identity(), ready_permit(), core(), 4,
      kFixtureOutputCapacity, kCommandsPerLocalDay + 1,
      kFixtureMaximumPendingPublications);
  RetainedRecoveryConsumer consumer;
  consumer.offset_range = {
      .earliest_retained_offset = kOpenOffset,
      .end_offset =
          kOpenOffset + static_cast<std::int64_t>(kCommandsPerLocalDay) + 1,
      .committed_offset =
          kOpenOffset + static_cast<std::int64_t>(kCommandsPerLocalDay) + 1};
  consumer.retained.reserve(kCommandsPerLocalDay + 1);
  consumer.retained.push_back(open_record(kOpenOffset));
  for (std::size_t index = 0; index < kCommandsPerLocalDay / 2; ++index) {
    const auto sell_offset = kOpenOffset + 1 + static_cast<std::int64_t>(index * 2);
    consumer.retained.push_back(matched_order_record(
        sell_offset, static_cast<std::uint64_t>((index * 2) + 2),
        simplematch::common::v2::SIDE_SELL));
    consumer.retained.push_back(matched_order_record(
        sell_offset + 1, static_cast<std::uint64_t>((index * 2) + 3),
        simplematch::common::v2::SIDE_BUY));
  }
  RecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start(&store)) << replay.status().reason;
  EXPECT_EQ(consumer.maximum_requested_batch_size, 4U);
  EXPECT_EQ(consumer.read_batch_calls, (kCommandsPerLocalDay + 1 + 3) / 4);
  EXPECT_EQ(
      consumer.seek_offsets,
      std::vector<std::int64_t>{kOpenOffset + static_cast<std::int64_t>(kCommandsPerLocalDay) + 1});
  EXPECT_EQ(replay.status().state, PartitionSessionState::kOpen);
  EXPECT_EQ(replay.status().pending_input_count, 0U);
  EXPECT_EQ(replay.status().pending_publication_count, 0U);
  EXPECT_TRUE(publisher.records.empty());

  EXPECT_TRUE(driver.shutdown(std::chrono::seconds(10)));
  std::filesystem::remove(path);
}

TEST(MatchingPartitionRuntimeDriverTest, ScansAndReplaysRetainedBatchesWithoutABaseline) {
  const auto path =
      std::filesystem::temp_directory_path() / "simplematch-driver-scan-baseline.json";
  std::filesystem::remove(path);

  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  consumer.offset_range = {
      .earliest_retained_offset = 10, .end_offset = 12, .committed_offset = 12};
  consumer.retained = {open_record(10), order_record(11)};
  RecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());
  PvcBaselineMetadataStore const store(path.string());

  ASSERT_TRUE(driver.start(&store));
  EXPECT_EQ(consumer.read_batch_calls, 2U);
  EXPECT_EQ(consumer.maximum_requested_batch_size, 4U);
  EXPECT_EQ(consumer.seek_offsets, std::vector<std::int64_t>{12});
  EXPECT_EQ(consumer.calls,
            (std::vector<std::string>{"assign", "offsets", "read:10:12:4",
                                      "read:10:12:4", "seek:12"}));
  EXPECT_TRUE(publisher.records.empty());
  std::filesystem::remove(path);
}

TEST(MatchingPartitionRuntimeDriverTest, RejectsBaselineAheadOfKafkaCommitWatermark) {
  const auto path =
      std::filesystem::temp_directory_path() / "simplematch-driver-ahead-baseline.json";
  std::filesystem::remove(path);
  PvcBaselineMetadataStore const store(path.string());
  store.save(PartitionBaselineMetadata{.assignment = assignment(),
                                       .identity = identity(),
                                       .open_barrier_offset = 10,
                                       .committed_offset = 11});

  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  consumer.offset_range = {
      .earliest_retained_offset = 10, .end_offset = 12, .committed_offset = 11};
  consumer.retained = {open_record(10), order_record(11)};
  RecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr, sanitizer_tolerant_supervisor_options());

  EXPECT_FALSE(driver.start(&store));
  EXPECT_EQ(consumer.calls, (std::vector<std::string>{"assign", "offsets"}));
  EXPECT_TRUE(consumer.seek_offsets.empty());
  EXPECT_TRUE(publisher.records.empty());
  std::filesystem::remove(path);
}

TEST(MatchingPartitionRuntimeDriverTest,
     StalePvcBaselineReplaysThroughKafkaCommitWithoutRepublishing) {
  constexpr std::int64_t kOpenOffset = 10;
  constexpr std::int64_t kPvcLast = 11;
  constexpr std::int64_t kBrokerNext = 14;
  constexpr std::int64_t kFirstUncommittedNext = 15;
  constexpr std::uint64_t kFirstCommittedOrder = 4;
  constexpr std::uint64_t kSecondCommittedOrder = 5;
  constexpr std::uint64_t kUncommittedOrder = 6;
  const ScopedRecoveryBaseline fixture;
  const PvcBaselineMetadataStore store(fixture.path().string());
  store.save(PartitionBaselineMetadata{.assignment = assignment(),
                                       .identity = identity(),
                                       .open_barrier_offset = kOpenOffset,
                                       .committed_offset = kPvcLast});
  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  consumer.offset_range = {.earliest_retained_offset = kOpenOffset,
                           .end_offset = kFirstUncommittedNext,
                           .committed_offset = kBrokerNext};
  consumer.retained = {
      open_record(kOpenOffset), order_record(kPvcLast),
      matched_order_record(kPvcLast + 1, kFirstCommittedOrder,
                           simplematch::common::v2::SIDE_SELL),
      matched_order_record(kBrokerNext - 1, kSecondCommittedOrder,
                           simplematch::common::v2::SIDE_SELL),
      matched_order_record(kBrokerNext, kUncommittedOrder,
                           simplematch::common::v2::SIDE_SELL)};
  RecordingPublisher publisher;
  publisher.on_persisted = [&consumer](const MatchingEventRecord& record) {
    consumer.calls.push_back("publish:" +
                             std::to_string(record.source_input_offset));
  };
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start(&store));
  EXPECT_EQ(consumer.calls,
            (std::vector<std::string>{"assign", "offsets", "read:10:14:4",
                                      "seek:14"}));
  EXPECT_TRUE(consumer.committed_offsets.empty());
  EXPECT_TRUE(publisher.records.empty());
  EXPECT_EQ(replay.baseline_metadata(),
            (PartitionBaselineMetadata{.assignment = assignment(),
                                       .identity = identity(),
                                       .open_barrier_offset = kOpenOffset,
                                       .committed_offset = kBrokerNext - 1}));

  ASSERT_EQ(driver.run_once(), MatchingPartitionDriverStep::kProcessed);
  EXPECT_EQ(consumer.calls, (std::vector<std::string>{
                                "assign", "offsets", "read:10:14:4", "seek:14",
                                "poll", "publish:14", "commit:15"}));
  EXPECT_EQ(consumer.committed_offsets,
            (std::vector<std::int64_t>{kFirstUncommittedNext}));
  ASSERT_EQ(publisher.records.size(), 1U);
  EXPECT_EQ(publisher.records.at(0).source_input_offset, kBrokerNext);
}

TEST(MatchingPartitionRuntimeDriverTest,
     StalePvcBaselineFailsClosedWhenCommittedSuffixIsMissing) {
  constexpr std::int64_t kOpenOffset = 10;
  constexpr std::int64_t kPvcLast = 11;
  constexpr std::int64_t kBrokerNext = 14;
  const ScopedRecoveryBaseline fixture;
  const PvcBaselineMetadataStore store(fixture.path().string());
  store.save(PartitionBaselineMetadata{.assignment = assignment(),
                                       .identity = identity(),
                                       .open_barrier_offset = kOpenOffset,
                                       .committed_offset = kPvcLast});
  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  consumer.offset_range = {.earliest_retained_offset = kOpenOffset,
                           .end_offset = kBrokerNext,
                           .committed_offset = kBrokerNext};
  consumer.retained = {open_record(kOpenOffset), order_record(kPvcLast)};
  RecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  EXPECT_FALSE(driver.start(&store));
  EXPECT_EQ(replay.status().reason, "MATCHING_REPLAY_RETENTION_GAP");
  EXPECT_TRUE(consumer.seek_offsets.empty());
  EXPECT_TRUE(consumer.committed_offsets.empty());
  EXPECT_TRUE(publisher.records.empty());
}

TEST(MatchingPartitionRuntimeDriverTest, NullBaselineStoreBypassesRecoveryIo) {
  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  RecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  ASSERT_TRUE(driver.start());
  EXPECT_EQ(consumer.calls, (std::vector<std::string>{"assign"}));
  EXPECT_TRUE(publisher.records.empty());
}

TEST(MatchingPartitionRuntimeDriverTest,
     LoadsBaselineAfterOffsetsEvenWhenCommitIsMissingOrNonpositive) {
  for (const auto committed :
       {std::optional<std::int64_t>{}, std::optional<std::int64_t>{0},
        std::optional<std::int64_t>{-1}}) {
    const ScopedRecoveryBaseline fixture;
    const PvcBaselineMetadataStore store(fixture.path().string());
    auto replay = coordinator();
    RetainedRecoveryConsumer consumer;
    consumer.offset_range.committed_offset = committed;
    consumer.on_offsets = [&fixture] {
      // The file does not exist before offsets(). Loading it afterwards fails.
      std::ofstream output(fixture.path());
      output << "not valid JSON";
      output.close();
      ASSERT_TRUE(output);
    };
    RecordingPublisher publisher;
    MatchingPartitionRuntimeDriver driver(
        consumer, replay, publisher, nullptr,
        sanitizer_tolerant_supervisor_options());

    EXPECT_THROW(static_cast<void>(driver.start(&store)), std::runtime_error);
    EXPECT_EQ(consumer.calls, (std::vector<std::string>{"assign", "offsets"}));
    EXPECT_TRUE(publisher.records.empty());
  }
}

TEST(MatchingPartitionRuntimeDriverTest,
     RetainedReaderExceptionsEscapeStartupWithoutSeekOrPublication) {
  for (const bool has_baseline : {false, true}) {
    SCOPED_TRACE(has_baseline);
    const ScopedRecoveryBaseline fixture;
    const PvcBaselineMetadataStore store(fixture.path().string());
    if (has_baseline) {
      store.save(PartitionBaselineMetadata{.assignment = assignment(),
                                           .identity = identity(),
                                           .open_barrier_offset = 10,
                                           .committed_offset = 11});
    }
    auto replay = coordinator();
    RetainedRecoveryConsumer consumer;
    consumer.throw_on_read = true;
    RecordingPublisher publisher;
    MatchingPartitionRuntimeDriver driver(
        consumer, replay, publisher, nullptr,
        sanitizer_tolerant_supervisor_options());

    EXPECT_THROW(static_cast<void>(driver.start(&store)), std::runtime_error);
    EXPECT_EQ(consumer.calls,
              (std::vector<std::string>{"assign", "offsets", "read:10:12:4"}));
    EXPECT_EQ(replay.status().state, PartitionSessionState::kAwaitingOpen);
    EXPECT_TRUE(consumer.committed_offsets.empty());
    EXPECT_TRUE(publisher.records.empty());
  }
}

TEST(MatchingPartitionRuntimeDriverTest,
     SeekExceptionEscapesOnlyAfterRecoveryRestoresCommittedWatermark) {
  const ScopedRecoveryBaseline fixture;
  const PvcBaselineMetadataStore store(fixture.path().string());
  const PartitionBaselineMetadata baseline{.assignment = assignment(),
                                           .identity = identity(),
                                           .open_barrier_offset = 10,
                                           .committed_offset = 11};
  store.save(baseline);
  auto replay = coordinator();
  RetainedRecoveryConsumer consumer;
  consumer.retained = {open_record(10), order_record(11)};
  consumer.throw_on_seek = true;
  RecordingPublisher publisher;
  MatchingPartitionRuntimeDriver driver(
      consumer, replay, publisher, nullptr,
      sanitizer_tolerant_supervisor_options());

  EXPECT_THROW(static_cast<void>(driver.start(&store)), std::runtime_error);
  EXPECT_EQ(consumer.calls,
            (std::vector<std::string>{"assign", "offsets", "read:10:12:4",
                                      "seek:12"}));
  EXPECT_EQ(replay.baseline_metadata(), std::optional{baseline});
  EXPECT_EQ(replay.status().highest_contiguous_completed_offset, 11);
  EXPECT_EQ(replay.status().state, PartitionSessionState::kOpen);
  EXPECT_TRUE(consumer.committed_offsets.empty());
  EXPECT_TRUE(publisher.records.empty());
}

TEST(MatchingPartitionRuntimeDriverTest,
     SameRawCommandLogProducesIdenticalEventsAcrossAsyncAckSchedules) {
  auto two_fill_buy =
      matched_order_record(13, 21, simplematch::common::v2::SIDE_BUY);
  simplematch::matching::runtime::v1::MatchingCommand decoded;
  ASSERT_TRUE(decoded.ParseFromString(two_fill_buy.value));
  decoded.mutable_new_order()->set_quantity_shares(200);
  two_fill_buy.value = decoded.SerializeAsString();

  auto missing_cancel = base_command(indexed_uuid(24));
  auto* cancel = missing_cancel.mutable_cancel_order();
  cancel->set_order_id(indexed_uuid(0xdead));
  cancel->set_account_id(indexed_uuid(0x20000a));
  cancel->mutable_instrument()->set_venue_mic("XTAI");
  cancel->mutable_instrument()->set_symbol("2330");
  cancel->set_side(simplematch::common::v2::SIDE_SELL);
  auto close = base_command(indexed_uuid(25));
  close.mutable_close_barrier();

  const std::vector<AssignedCommandRecord> log{
      open_record(10),
      matched_order_record(11, 20, simplematch::common::v2::SIDE_SELL),
      matched_order_record(12, 22, simplematch::common::v2::SIDE_SELL),
      two_fill_buy,
      {.assignment = assignment(),
       .offset = 14,
       .key = missing_cancel.header().command_id(),
       .value = missing_cancel.SerializeAsString()},
      {.assignment = assignment(),
       .offset = 15,
       .key = close.header().command_id(),
       .value = close.SerializeAsString()}};

  struct Result {
    std::vector<MatchingEventRecord> records;
    std::vector<std::int64_t> commits;
    std::uint64_t state_checksum{};
    std::size_t delayed_ack_steps{};
  };
  const auto run = [&](std::uint32_t seed,
                       std::size_t minimum_ack_delay) -> std::optional<Result> {
    constexpr auto kAsyncScheduleInputCapacity = 8;
    auto engine = core();
    const auto* engine_view = engine.get();
    PartitionReplayCoordinator coordinator(
        assignment(), identity(), ready_permit(), std::move(engine),
        kAsyncScheduleInputCapacity, kFixtureOutputCapacity,
        kFixtureMaximumDistinctCommands, kFixtureMaximumPendingPublications);
    RecordingConsumer consumer;
    consumer.records.insert(consumer.records.end(), log.begin(), log.end());
    AsyncRecordingPublisher publisher;
    MatchingPartitionRuntimeDriver driver(
        consumer, coordinator, publisher, nullptr,
        sanitizer_tolerant_supervisor_options());
    if (!driver.start()) {
      ADD_FAILURE() << "Matching runtime failed to start";
      return std::nullopt;
    }

    std::mt19937 scheduling(seed);
    std::vector<MatchingEventRecord> acknowledged_records;
    std::size_t next_ack = 0;
    std::size_t delayed_ack_steps = 0;
    std::size_t ack_wait = 0;
    bool completed = false;
    constexpr auto kAsyncScheduleMaximumSteps = 300;
    // The buy at offset 13 completes only after both trade events are ACKed.
    constexpr std::array<std::int64_t, 5> maximum_safe_next_offsets{
        11, 12, 13, 13, 16};
    for (std::size_t step = 0; step < kAsyncScheduleMaximumSteps; ++step) {
      if (next_ack < publisher.submissions.size()) {
        if (ack_wait >= minimum_ack_delay &&
            (scheduling() % 2 == 0 || ack_wait >= minimum_ack_delay + 4)) {
          const auto& submission = publisher.submissions[next_ack++];
          publisher.completions.push_back(
              {submission.publication_id,
               MatchingPublicationDelivery::kPersisted});
          acknowledged_records.push_back(submission.record);
          ack_wait = 0;
        } else {
          ++ack_wait;
          ++delayed_ack_steps;
        }
      }
      if (scheduling() % 3 == 0) {
        std::this_thread::yield();
      }
      const auto result = driver.run_once();
      if (!consumer.committed_offsets.empty()) {
        if (acknowledged_records.size() > 4) {
          ADD_FAILURE() << "Unexpected number of acknowledged outputs";
          return std::nullopt;
        }
        EXPECT_LE(consumer.committed_offsets.back(),
                  maximum_safe_next_offsets[acknowledged_records.size()]);
      }
      if (result == MatchingPartitionDriverStep::kFailedClosed ||
          result == MatchingPartitionDriverStep::kOwnershipDenied) {
        ADD_FAILURE() << "Unexpected terminal Driver status at step " << step;
        return std::nullopt;
      }
      const auto status = coordinator.status();
      if (consumer.records.empty() &&
          next_ack == publisher.submissions.size() &&
          status.pending_input_count == 0 &&
          status.pending_publication_count == 0 &&
          !consumer.committed_offsets.empty() &&
          consumer.committed_offsets.back() == 16) {
        completed = true;
        break;
      }
    }
    if (!completed || !driver.shutdown(std::chrono::seconds(2))) {
      ADD_FAILURE()
          << "Runtime did not drain and commit the complete command log";
      return std::nullopt;
    }
    return Result{std::move(acknowledged_records), consumer.committed_offsets,
                  engine_view->deterministic_state_checksum(),
                  delayed_ack_steps};
  };

  const auto fast = run(0x20261124U, 0);
  const auto delayed = run(0x20261125U, 10);
  ASSERT_TRUE(fast.has_value());
  ASSERT_TRUE(delayed.has_value());
  EXPECT_GT(delayed->delayed_ack_steps, fast->delayed_ack_steps);
  EXPECT_GE(delayed->delayed_ack_steps, 40U);
  ASSERT_EQ(fast->records.size(), 4U);
  ASSERT_EQ(fast->records.size(), delayed->records.size());
  constexpr std::array<std::int64_t, 4> expected_offsets{11, 12, 13, 13};
  constexpr std::array<std::int32_t, 4> expected_indices{0, 0, 0, 1};
  for (std::size_t index = 0; index < fast->records.size(); ++index) {
    SCOPED_TRACE(index);
    const auto& expected = fast->records[index];
    const auto& actual = delayed->records[index];
    EXPECT_EQ(expected.source_input_offset, expected_offsets[index]);
    EXPECT_EQ(expected.output_index, expected_indices[index]);
    EXPECT_EQ(expected.key, actual.key);
    EXPECT_EQ(expected.value, actual.value);
    EXPECT_EQ(expected.partition_id, actual.partition_id);
    EXPECT_EQ(expected.source_input_offset, actual.source_input_offset);
    EXPECT_EQ(expected.output_index, actual.output_index);
  }
  EXPECT_NE(fast->records[2].key, fast->records[3].key);
  ASSERT_FALSE(fast->commits.empty());
  ASSERT_FALSE(delayed->commits.empty());
  EXPECT_TRUE(std::is_sorted(fast->commits.begin(), fast->commits.end()));
  EXPECT_TRUE(std::is_sorted(delayed->commits.begin(), delayed->commits.end()));
  EXPECT_EQ(fast->commits.back(), 16);
  EXPECT_EQ(delayed->commits.back(), 16);
  EXPECT_EQ(fast->state_checksum, delayed->state_checksum);
}

} // namespace
} // namespace simplematch::matching
