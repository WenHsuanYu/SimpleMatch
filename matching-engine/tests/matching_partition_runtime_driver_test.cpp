#include "simplematch/matching/runtime/matching_partition_runtime_driver.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <deque>
#include <filesystem>
#include <functional>
#include <iomanip>
#include <memory>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "matching_runtime_v1.pb.h"

namespace simplematch::matching {
namespace {

constexpr std::string_view kArtifactIdentity =
    "2026-08-11:7cd06c51691bcde248e606ed1adfaddc4bd10ece582a6803fd2f04155a032943";
constexpr std::string_view kImageDigest =
    "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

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

std::unique_ptr<DeterministicMatchingCore> core() {
  return std::make_unique<DeterministicMatchingCore>(
      std::vector<CoreInstrument>{CoreInstrument::create("XTAI", "2330").value()}, 8, 0);
}

PartitionReplayCoordinator coordinator() {
  return PartitionReplayCoordinator(
      assignment(), identity(), ready_permit(), core(), 4, 32, 32, 64);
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
  command.mutable_open_barrier()->set_expected_partition_count(15);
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
  order->set_quantity_shares(100);
  order->set_limit_price_units(1'000'000);
  order->set_order_type(simplematch::common::v2::ORDER_TYPE_LIMIT);
  order->set_time_in_force(simplematch::common::v2::TIME_IN_FORCE_ROD);
  return {.assignment = assignment(),
          .offset = offset,
          .key = command.header().command_id(),
          .value = command.SerializeAsString()};
}

std::string indexed_uuid(std::uint64_t index) {
  std::ostringstream value;
  value << "0198a001-0000-7000-8000-" << std::hex << std::setw(12) << std::setfill('0') << index;
  return value.str();
}

AssignedCommandRecord matched_order_record(
    std::int64_t offset, std::uint64_t command_index, simplematch::common::v2::Side side) {
  auto command = base_command(indexed_uuid(command_index));
  auto *order = command.mutable_new_order();
  order->set_order_id(indexed_uuid(0x100000 + command_index));
  order->set_account_id(indexed_uuid(0x200000 + (command_index / 2)));
  order->mutable_instrument()->set_venue_mic("XTAI");
  order->mutable_instrument()->set_symbol("2330");
  order->set_side(side);
  order->set_quantity_shares(100);
  order->set_limit_price_units(1'000'000);
  order->set_order_type(simplematch::common::v2::ORDER_TYPE_LIMIT);
  order->set_time_in_force(simplematch::common::v2::TIME_IN_FORCE_ROD);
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
  order->set_quantity_shares(100);
  order->set_limit_price_units(1'000'000);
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
    return true;
  }

  bool available{true};
  std::size_t publish_attempts{};
  std::size_t failed_attempts_remaining{};
  std::vector<MatchingEventRecord> records;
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
  void assign(const DirectKafkaPartitionAssignment &value) override { assigned = value; }

  std::optional<AssignedCommandRecord> poll() override { return std::nullopt; }

  void commit_synchronously(std::int64_t next_offset) override {
    committed_offsets.push_back(next_offset);
  }

  DirectKafkaPartitionOffsets offsets() override { return offset_range; }

  std::vector<AssignedCommandRecord> read_retained_batch(
      std::int64_t first_offset,
      std::int64_t end_offset,
      std::size_t maximum_records) override {
    ++read_batch_calls;
    maximum_requested_batch_size = std::max(maximum_requested_batch_size, maximum_records);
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

  void seek(std::int64_t next_offset) override { seek_offsets.push_back(next_offset); }

  DirectKafkaPartitionOffsets offset_range{
      .earliest_retained_offset = 10, .end_offset = 12, .committed_offset = 12};
  std::vector<AssignedCommandRecord> retained;
  std::optional<DirectKafkaPartitionAssignment> assigned;
  std::vector<std::int64_t> committed_offsets;
  std::vector<std::int64_t> seek_offsets;
  std::size_t read_batch_calls{};
  std::size_t maximum_requested_batch_size{};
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
  PartitionReplayCoordinator replay(assignment(), identity(), permit, core(), 4,
                                    32, 32, 64);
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
  PartitionReplayCoordinator original(assignment(), identity(), ready_permit(),
                                      std::move(original_core), 4, 32, 32, 64);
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
  PartitionReplayCoordinator restarted(assignment(), identity(), ready_permit(),
                                       std::move(replay_core), 4, 32, 32, 64);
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
  const auto first_id = publisher.submissions.front().publication_id;
  publisher.completions.push_back({first_id, MatchingPublicationDelivery::kPossiblyPersisted});
  EXPECT_EQ(driver.run_once(), MatchingPartitionDriverStep::kBackpressured);
  EXPECT_EQ(consumer.committed_offsets, std::vector<std::int64_t>{11});
  ASSERT_EQ(publisher.submissions.size(), 2U);
  EXPECT_EQ(publisher.submissions.back().publication_id, first_id);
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
  permit->report_renewal_uncertainty(std::chrono::steady_clock::time_point{});
  permit->evaluate_at(std::chrono::steady_clock::time_point{} + std::chrono::seconds(5));
  auto replay = PartitionReplayCoordinator(assignment(), identity(), permit, core(), 4, 32, 32, 64);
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
  PartitionReplayCoordinator replay(assignment(), identity(), permit, core(), 4,
                                    32, 32, 64);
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
      permit->report_renewal_uncertainty(
          std::chrono::steady_clock::time_point{});
      permit->evaluate_at(std::chrono::steady_clock::time_point{} +
                          std::chrono::seconds(5));
    }
  };

  EXPECT_FALSE(driver.shutdown(std::chrono::seconds(5)));
  EXPECT_EQ(permit->status().state, PartitionOwnershipState::kSelfFenced);
  EXPECT_EQ(replay.status().pending_publication_count, 1U);
  EXPECT_EQ(publisher.submissions.size(), 1U);
  EXPECT_EQ(consumer.committed_offsets, std::vector<std::int64_t>{11});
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
      assignment(), identity(), ready_permit(), core(), 4, 32, kCommandsPerLocalDay + 1, 64);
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
  EXPECT_TRUE(consumer.seek_offsets.empty());
  EXPECT_TRUE(publisher.records.empty());
  std::filesystem::remove(path);
}

} // namespace
} // namespace simplematch::matching
