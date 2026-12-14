#include "simplematch/matching/runtime/partition_replay_coordinator.hpp"

#include <gtest/gtest.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <ios>
#include <limits>
#include <memory>
#include <nlohmann/json.hpp>
#include <nlohmann/json_fwd.hpp>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

#include "common_v2.pb.h"
#include "matching_runtime_v1.pb.h"
#include "simplematch/matching/config/matching_topology_profile.hpp"
#include "simplematch/matching/core/deterministic_matching_core.hpp"
#include "simplematch/matching/runtime/matching_event_publisher.hpp"
#include "simplematch/matching/runtime/matching_runtime.hpp"
#include "simplematch/matching/runtime/partition_ownership_permit.hpp"

#include "matching_test_support.hpp"
#include "sha256_failure_scope.hpp"

namespace simplematch::matching {
namespace {
constexpr auto kOversizeFirstOffset = 20;
constexpr auto kOversizeSecondOffset = 21;
constexpr auto kOversizeThirdOffset = 22;
constexpr auto kRetainedFirstOffset = 20;
constexpr auto kRetainedSecondOffset = 21;
constexpr int kFixturePermitFenceSeconds = 5;
constexpr int kFixtureExpectedPartitionCount = 5;
constexpr int kConflictingBarrierOffset = 11;
constexpr int kConflictingEventSchemaVersion = 2;
constexpr int kMalformedBarrierOffset = 21;
constexpr int kWrongKeyBarrierOffset = 23;
constexpr int kWrongAssignmentBarrierOffset = 24;
constexpr int kWrongImageBarrierOffset = 25;
constexpr int kShortReadBatchSize = 2;
constexpr int kGapFirstRecordOffset = 20;
constexpr int kGapSecondRecordOffset = 22;

constexpr auto kFixtureRestingPerSide = 8;
constexpr auto kFixtureQuantityShares = 100;
constexpr auto kFixtureLimitPriceUnits = 1'000'000;
constexpr std::size_t kLocalInputCapacity = 1'024;
constexpr std::size_t kLocalOutputCapacity = 1'048'576;
constexpr std::size_t kLocalDistinctCommandCapacity = 1'000'000;
constexpr std::size_t kLocalPendingPublicationCapacity = 819'201;
constexpr std::int32_t kLocalPartitionCount = 5;
constexpr std::int32_t kLocalLastPartition = 4;
constexpr std::int64_t kLocalOpenOffset = 10;
constexpr std::int64_t kLocalRestingOffset = 11;
constexpr std::int64_t kLocalTradeOffset = 12;

constexpr std::string_view kArtifactIdentity =
    "2026-08-11:7cd06c51691bcde248e606ed1adfaddc4bd10ece582a6803fd2f04155a032943";
constexpr std::string_view kImageDigest =
    "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

DirectKafkaPartitionAssignment assignment() {
  return {.topic = "matching.commands", .partition = 0};
}

DirectKafkaPartitionAssignment local_assignment() {
  auto result = assignment();
  result.profile = MatchingTopologyProfile::kLocalFiveFourHundred;
  return result;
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
      std::chrono::seconds(kFixturePermitFenceSeconds));
  EXPECT_TRUE(permit->confirm_renewal(
      PartitionOwnershipIdentity{0, "matching-0:pod-uid-123", "2026-08-11-regular"},
      std::chrono::steady_clock::time_point{}));
  return permit;
}

CoreInstrument instrument() {
  return test_support::checked_optional(CoreInstrument::create("XTAI", "2330"));
}

std::unique_ptr<DeterministicMatchingCore> core() {
  return std::make_unique<DeterministicMatchingCore>(
      std::vector<CoreInstrument>{instrument()}, kFixtureRestingPerSide, 0);
}

PartitionReplayCoordinator coordinator(
    std::shared_ptr<const PartitionOwnershipPermit> permit = ready_permit()) {
  return {assignment(),
          identity(),
          std::move(permit),
          core(),
          kLocalInputCapacity,
          kLocalOutputCapacity,
          kLocalDistinctCommandCapacity,
          kLocalPendingPublicationCapacity};
}

PartitionReplayCoordinator local_coordinator(
    std::size_t pending_capacity = kLocalPendingPublicationCapacity) {
  return {local_assignment(),
          identity(),
          ready_permit(),
          std::make_unique<DeterministicMatchingCore>(
              std::vector<CoreInstrument>{instrument()}, kFixtureRestingPerSide,
              0, MatchingTopologyProfile::kLocalFiveFourHundred),
          kLocalInputCapacity,
          kLocalOutputCapacity,
          kLocalDistinctCommandCapacity,
          pending_capacity};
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
  command.mutable_open_barrier()->set_expected_partition_count(kFixtureExpectedPartitionCount);
  command.mutable_open_barrier()->set_event_schema_version(1);
  command.mutable_open_barrier()->set_event_identity_version(1);
  command.mutable_open_barrier()->set_matching_image_digest(std::string(kImageDigest));
  return {.assignment = assignment(),
          .offset = offset,
          .key = command.header().command_id(),
          .value = command.SerializeAsString()};
}

AssignedCommandRecord close_record(std::int64_t offset) {
  auto command = base_command("0198a001-0000-7000-8000-000000000009");
  command.mutable_close_barrier();
  return {.assignment = assignment(),
          .offset = offset,
          .key = command.header().command_id(),
          .value = command.SerializeAsString()};
}

AssignedCommandRecord order_record(
    std::int64_t offset,
    std::string_view command_id,
    std::string_view order_id,
    simplematch::common::v2::Side side) {
  auto command = base_command(command_id);
  auto *order = command.mutable_new_order();
  order->set_order_id(std::string(order_id));
  order->set_account_id("0198a001-0000-7000-8000-0000000000aa");
  order->mutable_instrument()->set_venue_mic("XTAI");
  order->mutable_instrument()->set_symbol("2330");
  order->set_side(side);
  order->set_quantity_shares(kFixtureQuantityShares);
  order->set_limit_price_units(kFixtureLimitPriceUnits);
  order->set_order_type(simplematch::common::v2::ORDER_TYPE_LIMIT);
  order->set_time_in_force(simplematch::common::v2::TIME_IN_FORCE_ROD);
  return {.assignment = assignment(),
          .offset = offset,
          .key = command.header().command_id(),
          .value = command.SerializeAsString()};
}

TEST(PartitionReplayCoordinatorTest, DigestFailureRejectsInputBeforeAdmission) {
  auto runtime = coordinator();
  ASSERT_EQ(runtime.ingest(open_record(10)), PartitionReplayResult::kAccepted);
  ASSERT_TRUE(runtime.acknowledge_commit(11));
  const auto baseline = runtime.baseline_metadata();
  ASSERT_TRUE(baseline.has_value());
  const auto record = order_record(
      11, "0198a001-0000-7000-8000-000000000002",
      "0198a001-0000-7000-8000-000000000012", simplematch::common::v2::SIDE_BUY);

  const test_support::UnavailableSha256 unavailable;
  EXPECT_EQ(runtime.ingest_for_threaded_writer(record), PartitionReplayResult::kFailedClosed);
  EXPECT_EQ(runtime.status().state, PartitionSessionState::kFailedClosed);
  EXPECT_EQ(runtime.status().reason, "MATCHING_COMMAND_FINGERPRINT_FAILED");
  EXPECT_EQ(runtime.status().pending_input_count, 0U);
  EXPECT_EQ(runtime.runtime().input_size(), 0U);
  EXPECT_FALSE(runtime.next_unacknowledged_publication().has_value());
  EXPECT_FALSE(runtime.next_commit_offset().has_value());
  EXPECT_FALSE(runtime.acknowledge_commit(12));
  EXPECT_EQ(runtime.baseline_metadata(), baseline);
}

TEST(PartitionReplayCoordinatorTest, DigestFailureCannotPublishOrCommitExecutedInput) {
  auto runtime = coordinator();
  ASSERT_EQ(runtime.ingest(open_record(10)), PartitionReplayResult::kAccepted);
  ASSERT_TRUE(runtime.acknowledge_commit(11));
  const auto baseline = runtime.baseline_metadata();
  ASSERT_TRUE(baseline.has_value());
  const auto record = order_record(
      11, "0198a001-0000-7000-8000-000000000002",
      "0198a001-0000-7000-8000-000000000012", simplematch::common::v2::SIDE_BUY);
  ASSERT_EQ(runtime.ingest_for_threaded_writer(record), PartitionReplayResult::kAccepted);
  ASSERT_EQ(runtime.runtime().process_one(), MatchingRuntimeStep::kProcessed);
  ASSERT_EQ(runtime.status().pending_input_count, 1U);

  const test_support::UnavailableSha256 unavailable;
  EXPECT_EQ(runtime.drain_threaded_outputs(), PartitionReplayResult::kFailedClosed);
  EXPECT_EQ(runtime.status().state, PartitionSessionState::kFailedClosed);
  EXPECT_EQ(runtime.status().reason, "MATCHING_EVENT_ENCODING_FAILED");
  EXPECT_EQ(runtime.status().pending_publication_count, 0U);
  EXPECT_FALSE(runtime.next_unacknowledged_publication().has_value());
  EXPECT_FALSE(runtime.next_commit_offset().has_value());
  EXPECT_FALSE(runtime.acknowledge_commit(12));
  EXPECT_EQ(runtime.baseline_metadata(), baseline);
}

TEST(PartitionReplayCoordinatorTest, RequiresOnePinnedOpenBarrierBeforeOrders) {
  auto runtime = coordinator();

  EXPECT_EQ(
      runtime.ingest(order_record(
          10,
          "0198a001-0000-7000-8000-000000000002",
          "0198a001-0000-7000-8000-000000000012",
          simplematch::common::v2::SIDE_BUY)),
      PartitionReplayResult::kFailedClosed);
  EXPECT_EQ(runtime.status().state, PartitionSessionState::kFailedClosed);
}

TEST(PartitionReplayCoordinatorTest,
     PendingOpenBarrierCannotContinueAfterRuntimeFailure) {
  auto runtime = coordinator();
  ASSERT_EQ(runtime.ingest_for_threaded_writer(open_record(10)),
            PartitionReplayResult::kAccepted);
  ASSERT_EQ(runtime.status().pending_input_count, 1U);

  runtime.record_runtime_failure("MATCHING_TEST_TERMINAL_FAILURE");

  EXPECT_EQ(runtime.continue_processing(),
            PartitionReplayResult::kFailedClosed);
  EXPECT_EQ(runtime.status().state, PartitionSessionState::kFailedClosed);
  EXPECT_EQ(runtime.status().reason, "MATCHING_TEST_TERMINAL_FAILURE");
  EXPECT_EQ(runtime.status().pending_input_count, 1U);
  EXPECT_FALSE(runtime.next_commit_offset().has_value());
  EXPECT_FALSE(runtime.acknowledge_commit(11));
}

TEST(PartitionReplayCoordinatorTest,
     LateOpenBarrierEndMarkerCannotReviveRuntimeFailure) {
  auto runtime = coordinator();
  ASSERT_EQ(runtime.ingest_for_threaded_writer(open_record(10)),
            PartitionReplayResult::kAccepted);
  ASSERT_EQ(runtime.runtime().process_one(), MatchingRuntimeStep::kProcessed);

  runtime.record_runtime_failure("MATCHING_TEST_TERMINAL_FAILURE");

  EXPECT_EQ(runtime.drain_threaded_outputs(),
            PartitionReplayResult::kFailedClosed);
  EXPECT_EQ(runtime.status().state, PartitionSessionState::kFailedClosed);
  EXPECT_EQ(runtime.status().reason, "MATCHING_TEST_TERMINAL_FAILURE");
  EXPECT_FALSE(runtime.next_commit_offset().has_value());
  EXPECT_FALSE(runtime.acknowledge_commit(11));
}

TEST(PartitionReplayCoordinatorTest,
     LateCloseBarrierEndMarkerCannotReviveRuntimeFailure) {
  auto runtime = coordinator();
  ASSERT_EQ(runtime.ingest(open_record(10)), PartitionReplayResult::kAccepted);
  ASSERT_TRUE(runtime.acknowledge_commit(11));
  ASSERT_EQ(runtime.ingest_for_threaded_writer(close_record(11)),
            PartitionReplayResult::kAccepted);
  ASSERT_EQ(runtime.runtime().process_one(), MatchingRuntimeStep::kProcessed);

  runtime.record_runtime_failure("MATCHING_TEST_TERMINAL_FAILURE");

  EXPECT_EQ(runtime.drain_threaded_outputs(),
            PartitionReplayResult::kFailedClosed);
  EXPECT_EQ(runtime.status().state, PartitionSessionState::kFailedClosed);
  EXPECT_EQ(runtime.status().reason, "MATCHING_TEST_TERMINAL_FAILURE");
  EXPECT_FALSE(runtime.next_commit_offset().has_value());
  EXPECT_FALSE(runtime.acknowledge_commit(12));
}

TEST(PartitionReplayCoordinatorTest, AcknowledgesOutputsBeforeAdvancingTheContiguousWatermark) {
  auto runtime = coordinator();
  const auto open = open_record(10);
  const auto sell = order_record(
      11,
      "0198a001-0000-7000-8000-000000000002",
      "0198a001-0000-7000-8000-000000000012",
      simplematch::common::v2::SIDE_SELL);
  const auto buy = order_record(
      12,
      "0198a001-0000-7000-8000-000000000003",
      "0198a001-0000-7000-8000-000000000013",
      simplematch::common::v2::SIDE_BUY);

  ASSERT_EQ(runtime.ingest(open), PartitionReplayResult::kAccepted);
  ASSERT_EQ(runtime.next_commit_offset(), 11);
  ASSERT_TRUE(runtime.acknowledge_commit(11));
  ASSERT_EQ(runtime.ingest(sell), PartitionReplayResult::kAccepted);
  ASSERT_EQ(runtime.ingest(buy), PartitionReplayResult::kAccepted);

  EXPECT_EQ(runtime.acknowledge_published(12, 0), PartitionReplayResult::kAccepted);
  EXPECT_FALSE(runtime.next_commit_offset().has_value());
  EXPECT_EQ(runtime.acknowledge_published(11, 0), PartitionReplayResult::kAccepted);
  EXPECT_EQ(runtime.next_commit_offset(), 13);
}

TEST(PartitionReplayCoordinatorTest,
     FatalDeliveryStopsFurtherPublicationAndCommit) {
  auto runtime = coordinator();
  ASSERT_EQ(runtime.ingest(open_record(10)), PartitionReplayResult::kAccepted);
  ASSERT_EQ(
      runtime.ingest(order_record(11, "0198a001-0000-7000-8000-000000000002",
                                  "0198a001-0000-7000-8000-000000000012",
                                  simplematch::common::v2::SIDE_BUY)),
      PartitionReplayResult::kAccepted);
  ASSERT_EQ(
      runtime.ingest(order_record(12, "0198a001-0000-7000-8000-000000000003",
                                  "0198a001-0000-7000-8000-000000000013",
                                  simplematch::common::v2::SIDE_BUY)),
      PartitionReplayResult::kAccepted);

  const auto first_id = runtime.publication_id_for(11, 0);
  const auto second_id = runtime.publication_id_for(12, 0);
  ASSERT_TRUE(first_id.has_value());
  ASSERT_TRUE(second_id.has_value());
  ASSERT_EQ(runtime.mark_publication_submitted(11, 0, test_support::checked_optional(first_id)),
            PartitionReplayResult::kAccepted);
  const auto remaining = runtime.next_unacknowledged_publication();
  ASSERT_TRUE(remaining.has_value());
  ASSERT_EQ(test_support::checked_optional(remaining).source_input_offset, 12);
  ASSERT_EQ(runtime.next_commit_offset(), 11);

  EXPECT_EQ(runtime.acknowledge_published(test_support::checked_optional(first_id),
                                          MatchingPublicationDelivery::kFatal),
            PartitionReplayResult::kFailedClosed);
  EXPECT_EQ(runtime.status().state, PartitionSessionState::kFailedClosed);
  EXPECT_EQ(runtime.status().reason, "MATCHING_PUBLICATION_FATAL_FAILURE");
  EXPECT_FALSE(runtime.next_unacknowledged_publication().has_value());
  EXPECT_EQ(runtime.mark_publication_submitted(12, 0, test_support::checked_optional(second_id)),
            PartitionReplayResult::kFailedClosed);
  EXPECT_EQ(runtime.acknowledge_published(
                test_support::checked_optional(first_id), MatchingPublicationDelivery::kPersisted),
            PartitionReplayResult::kFailedClosed);
  EXPECT_FALSE(runtime.next_commit_offset().has_value());
  EXPECT_FALSE(runtime.acknowledge_commit(11));
  EXPECT_EQ(runtime.status().reason, "MATCHING_PUBLICATION_FATAL_FAILURE");
}

TEST(PartitionReplayCoordinatorTest, AssignsASequenceToDeduplicatedInputsBeforeCommittingThem) {
  auto runtime = coordinator();

  ASSERT_EQ(runtime.ingest(open_record(10)), PartitionReplayResult::kAccepted);
  ASSERT_TRUE(runtime.acknowledge_commit(11));

  EXPECT_EQ(runtime.ingest(open_record(11)), PartitionReplayResult::kDuplicate);
  ASSERT_TRUE(runtime.next_commit_offset().has_value());
  EXPECT_EQ(test_support::checked_optional(runtime.next_commit_offset()), 12);
  EXPECT_TRUE(runtime.acknowledge_commit(12));
  EXPECT_FALSE(runtime.next_commit_offset().has_value());
}

TEST(PartitionReplayCoordinatorTest, AtomicZeroOutputAndDuplicateWaitForBrokerCommit) {
  auto runtime = coordinator();
  runtime.enable_atomic_publication();
  ASSERT_EQ(runtime.ingest(open_record(10)), PartitionReplayResult::kAccepted);
  const auto first = runtime.sealed_atomic_command();
  ASSERT_TRUE(first.has_value());
  EXPECT_EQ(first->source_offset, 10);
  EXPECT_TRUE(first->outputs.empty());
  EXPECT_EQ(runtime.status().state, PartitionSessionState::kAwaitingOpen);
  EXPECT_FALSE(runtime.next_commit_offset());
  EXPECT_FALSE(runtime.baseline_metadata());
  EXPECT_EQ(runtime.ingest(open_record(11)), PartitionReplayResult::kInputBackpressured);
  EXPECT_FALSE(runtime.acknowledge_atomic_commit(11));
  ASSERT_TRUE(runtime.acknowledge_atomic_commit(10));
  EXPECT_EQ(runtime.status().state, PartitionSessionState::kOpen);
  EXPECT_FALSE(runtime.sealed_atomic_command());
  EXPECT_FALSE(runtime.next_commit_offset());
  ASSERT_TRUE(runtime.baseline_metadata());
  EXPECT_EQ(runtime.baseline_metadata()->committed_offset, 10);

  ASSERT_EQ(runtime.ingest(open_record(11)), PartitionReplayResult::kDuplicate);
  const auto duplicate = runtime.sealed_atomic_command();
  ASSERT_TRUE(duplicate.has_value());
  EXPECT_EQ(duplicate->source_offset, 11);
  EXPECT_TRUE(duplicate->outputs.empty());
  EXPECT_FALSE(runtime.next_commit_offset());
  ASSERT_TRUE(runtime.acknowledge_atomic_commit(11));
  EXPECT_EQ(runtime.baseline_metadata()->committed_offset, 11);
}

TEST(PartitionReplayCoordinatorTest, AtomicCloseBarrierRemainsOpenUntilBrokerCommit) {
  auto runtime = coordinator();
  runtime.enable_atomic_publication();
  ASSERT_EQ(runtime.ingest(open_record(10)), PartitionReplayResult::kAccepted);
  ASSERT_TRUE(runtime.acknowledge_atomic_commit(10));
  ASSERT_EQ(runtime.ingest(close_record(11)), PartitionReplayResult::kAccepted);
  const auto closing = runtime.sealed_atomic_command();
  ASSERT_TRUE(closing.has_value());
  EXPECT_TRUE(closing->outputs.empty());
  EXPECT_EQ(runtime.status().state, PartitionSessionState::kOpen);
  EXPECT_EQ(runtime.baseline_metadata()->committed_offset, 10);
  ASSERT_TRUE(runtime.acknowledge_atomic_commit(11));
  EXPECT_EQ(runtime.status().state, PartitionSessionState::kClosed);
  EXPECT_EQ(runtime.baseline_metadata()->committed_offset, 11);
}

TEST(PartitionReplayCoordinatorTest, AtomicEventBatchRequiresSealedOutputsAndConfirmedCommit) {
  auto runtime = coordinator();
  runtime.enable_atomic_publication();
  ASSERT_EQ(runtime.ingest(open_record(10)), PartitionReplayResult::kAccepted);
  ASSERT_TRUE(runtime.acknowledge_atomic_commit(10));
  ASSERT_EQ(runtime.ingest(order_record(11,
      "0198a001-0000-7000-8000-000000000002",
      "0198a001-0000-7000-8000-000000000012",
      simplematch::common::v2::SIDE_SELL)), PartitionReplayResult::kAccepted);
  const auto batch = runtime.sealed_atomic_command();
  ASSERT_TRUE(batch.has_value());
  ASSERT_EQ(batch->outputs.size(), 1U);
  EXPECT_EQ(batch->source_offset, 11);
  EXPECT_EQ(batch->outputs[0].source_input_offset, 11);
  EXPECT_EQ(batch->outputs[0].output_index, 0);
  EXPECT_FALSE(runtime.next_commit_offset());
  EXPECT_EQ(runtime.ingest(close_record(12)), PartitionReplayResult::kInputBackpressured);
  ASSERT_TRUE(runtime.acknowledge_atomic_commit(11));
  EXPECT_EQ(runtime.baseline_metadata()->committed_offset, 11);
  EXPECT_FALSE(runtime.sealed_atomic_command());
}

TEST(PartitionReplayCoordinatorTest, ReusedCommandIdWithDifferentPayloadFailsClosed) {
  auto runtime = coordinator();
  ASSERT_EQ(runtime.ingest(open_record(10)), PartitionReplayResult::kAccepted);
  ASSERT_TRUE(runtime.acknowledge_commit(11));

  auto conflicting = open_record(kConflictingBarrierOffset);
  simplematch::matching::runtime::v1::MatchingCommand changed;
  ASSERT_TRUE(changed.ParseFromString(conflicting.value));
  changed.mutable_open_barrier()->set_event_schema_version(kConflictingEventSchemaVersion);
  conflicting.value = changed.SerializeAsString();

  EXPECT_EQ(runtime.ingest(conflicting), PartitionReplayResult::kFailedClosed);
  EXPECT_EQ(runtime.status().state, PartitionSessionState::kFailedClosed);
  EXPECT_EQ(runtime.status().reason, "MATCHING_COMMAND_IDENTITY_CONFLICT");
  EXPECT_FALSE(runtime.next_commit_offset().has_value());
}

TEST(PartitionReplayCoordinatorTest, RebuildsFromTheRetainedBarrierWithoutRepublishingCommittedEffects) {
  auto first = coordinator();
  const auto open = open_record(20);
  const auto sell = order_record(
      21,
      "0198a001-0000-7000-8000-000000000004",
      "0198a001-0000-7000-8000-000000000014",
      simplematch::common::v2::SIDE_SELL);
  ASSERT_EQ(first.ingest(open), PartitionReplayResult::kAccepted);
  ASSERT_TRUE(first.acknowledge_commit(21));
  ASSERT_EQ(first.ingest(sell), PartitionReplayResult::kAccepted);
  ASSERT_EQ(first.acknowledge_published(21, 0), PartitionReplayResult::kAccepted);
  ASSERT_TRUE(first.acknowledge_commit(22));
  const auto baseline = first.baseline_metadata();
  ASSERT_TRUE(baseline.has_value());

  auto restarted = coordinator();
  const std::vector<AssignedCommandRecord> retained{open, sell};
  ASSERT_EQ(restarted.recover(test_support::checked_optional(baseline), 20, retained), PartitionReplayResult::kRecovered);
  EXPECT_FALSE(restarted.next_unacknowledged_publication().has_value());

  ASSERT_EQ(
      restarted.ingest(order_record(
          22,
          "0198a001-0000-7000-8000-000000000005",
          "0198a001-0000-7000-8000-000000000015",
          simplematch::common::v2::SIDE_BUY)),
      PartitionReplayResult::kAccepted);
  ASSERT_TRUE(restarted.next_unacknowledged_publication().has_value());
  EXPECT_EQ(test_support::checked_optional(restarted.next_unacknowledged_publication()).source_input_offset, 22);

  auto missing = coordinator();
  EXPECT_EQ(
      missing.recover(test_support::checked_optional(baseline), 22, retained),
      PartitionReplayResult::kMissingRetainedOpenBarrier);
}

TEST(PartitionReplayCoordinatorTest, ReplaysIdenticalEventAfterOutputAckBeforeInputCommit) {
  auto before_crash = coordinator();
  const auto open = open_record(20);
  const auto sell = order_record(
      21,
      "0198a001-0000-7000-8000-000000000004",
      "0198a001-0000-7000-8000-000000000014",
      simplematch::common::v2::SIDE_SELL);

  ASSERT_EQ(before_crash.ingest(open), PartitionReplayResult::kAccepted);
  ASSERT_TRUE(before_crash.acknowledge_commit(21));
  ASSERT_EQ(before_crash.ingest(sell), PartitionReplayResult::kAccepted);
  const auto original = before_crash.next_unacknowledged_publication();
  ASSERT_TRUE(original.has_value());
  ASSERT_EQ(before_crash.acknowledge_published(21, 0), PartitionReplayResult::kAccepted);
  ASSERT_EQ(before_crash.next_commit_offset(), 22);

  auto restarted = coordinator();
  ASSERT_EQ(
      restarted.recover(
          PartitionBaselineMetadata{assignment(), identity(), 20, 20},
          20,
          std::vector<AssignedCommandRecord>{open}),
      PartitionReplayResult::kRecovered);
  ASSERT_EQ(restarted.ingest(sell), PartitionReplayResult::kAccepted);
  const auto replayed = restarted.next_unacknowledged_publication();
  ASSERT_TRUE(replayed.has_value());
  EXPECT_EQ(test_support::checked_optional(replayed).key, test_support::checked_optional(original).key);
  EXPECT_EQ(test_support::checked_optional(replayed).value, test_support::checked_optional(original).value);
}

TEST(PartitionReplayCoordinatorTest, RecoversRetainedRecordsWithinLocalBatchLimit) {
  auto restarted = coordinator();
  const std::vector<AssignedCommandRecord> retained{
      open_record(20),
      order_record(
          21,
          "0198a001-0000-7000-8000-000000000004",
          "0198a001-0000-7000-8000-000000000014",
          simplematch::common::v2::SIDE_SELL),
      order_record(
          22,
          "0198a001-0000-7000-8000-000000000005",
          "0198a001-0000-7000-8000-000000000015",
          simplematch::common::v2::SIDE_SELL),
      order_record(
          23,
          "0198a001-0000-7000-8000-000000000006",
          "0198a001-0000-7000-8000-000000000016",
          simplematch::common::v2::SIDE_SELL),
      order_record(
          24,
          "0198a001-0000-7000-8000-000000000007",
          "0198a001-0000-7000-8000-000000000017",
          simplematch::common::v2::SIDE_SELL)};
  std::size_t read_calls = 0;
  std::vector<std::size_t> requested_capacities;
  const RetainedRecordBatchReader reader =
      [&retained, &read_calls, &requested_capacities](
          std::int64_t first_offset,
          std::int64_t end_offset,
          std::size_t maximum_records) {
        ++read_calls;
        requested_capacities.push_back(maximum_records);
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
      };

  ASSERT_EQ(
      restarted.recover(
          PartitionBaselineMetadata{assignment(), identity(), 20, 24}, 20, reader),
      PartitionReplayResult::kRecovered);
  EXPECT_EQ(read_calls, 1U);
  EXPECT_EQ(requested_capacities, (std::vector<std::size_t>{kLocalInputCapacity}));
}

TEST(PartitionReplayCoordinatorTest,
     DiscoversLatestValidBarrierAcrossShortBatchesWithoutMutatingRuntime) {
  auto restarted = coordinator();
  auto malformed = open_record(kMalformedBarrierOffset);
  malformed.value = "not-a-command";
  auto wrong_key = open_record(kWrongKeyBarrierOffset);
  wrong_key.key = "wrong-key";
  auto wrong_assignment = open_record(kWrongAssignmentBarrierOffset);
  wrong_assignment.assignment.partition = 1;
  auto wrong_image = open_record(kWrongImageBarrierOffset);
  simplematch::matching::runtime::v1::MatchingCommand command;
  ASSERT_TRUE(command.ParseFromString(wrong_image.value));
  command.mutable_open_barrier()->set_matching_image_digest(
      "sha256:"
      "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb");
  wrong_image.value = command.SerializeAsString();
  const std::vector<AssignedCommandRecord> retained{
      open_record(20),  malformed,   open_record(22), wrong_key,
      wrong_assignment, wrong_image, close_record(26)};
  using Request = std::tuple<std::int64_t, std::int64_t, std::size_t>;
  std::vector<Request> requests;
  const RetainedRecordBatchReader reader =
      [&](std::int64_t first, std::int64_t end, std::size_t capacity) {
        requests.emplace_back(first, end, capacity);
        std::vector<AssignedCommandRecord> batch;
        for (const auto& record : retained) {
          if (record.offset >= first && record.offset < end) {
            batch.push_back(record);
            if (batch.size() == kShortReadBatchSize) {
              break;
            }
          }
        }
        return batch;
      };

  const auto baseline =
      restarted.discover_retained_recovery_baseline(20, 26, reader);
  ASSERT_TRUE(baseline.has_value());
  EXPECT_EQ(test_support::checked_optional(baseline),
            (PartitionBaselineMetadata{assignment(), identity(), 22, 26}));
  EXPECT_EQ(requests, (std::vector<Request>{
                          {20, 27, kLocalInputCapacity},
                          {22, 27, kLocalInputCapacity},
                          {24, 27, kLocalInputCapacity},
                          {26, 27, kLocalInputCapacity}}));
  EXPECT_EQ(restarted.status().state, PartitionSessionState::kAwaitingOpen);
  EXPECT_FALSE(
      restarted.status().highest_contiguous_completed_offset.has_value());
  EXPECT_FALSE(restarted.baseline_metadata().has_value());
}

TEST(PartitionReplayCoordinatorTest,
     ReplaysOnlyFromLatestValidRetainedBarrier) {
  auto restarted = coordinator();
  auto malformed = open_record(kMalformedBarrierOffset);
  malformed.value = "not-a-command";
  const std::vector<AssignedCommandRecord> retained{
      open_record(20), malformed, open_record(22), close_record(23)};

  ASSERT_EQ(restarted.recover_from_retained_records(20, 23, retained),
            PartitionReplayResult::kRecovered);
  EXPECT_EQ(restarted.baseline_metadata(),
            (PartitionBaselineMetadata{assignment(), identity(), 22, 23}));
  EXPECT_EQ(restarted.status().state, PartitionSessionState::kClosed);
  EXPECT_FALSE(restarted.next_unacknowledged_publication().has_value());
  EXPECT_FALSE(restarted.next_commit_offset().has_value());
}

TEST(PartitionReplayCoordinatorTest,
     ContinuesReplayAfterShortBatchesWithFullRequestedCapacity) {
  auto restarted = coordinator();
  using Request = std::tuple<std::int64_t, std::int64_t, std::size_t>;
  std::vector<Request> requests;
  const RetainedRecordBatchReader reader =
      [&](std::int64_t first, std::int64_t end, std::size_t capacity) {
        requests.emplace_back(first, end, capacity);
        // Identical Open Barrier bytes are duplicate commands at distinct
        // offsets.
        return std::vector<AssignedCommandRecord>{open_record(first)};
      };

  ASSERT_EQ(restarted.recover(
                PartitionBaselineMetadata{assignment(), identity(), 20, 24}, 20,
                reader),
            PartitionReplayResult::kRecovered);
  EXPECT_EQ(
      requests,
      (std::vector<Request>{
          {20, 25, kLocalInputCapacity},
          {21, 25, kLocalInputCapacity},
          {22, 25, kLocalInputCapacity},
          {23, 25, kLocalInputCapacity},
          {24, 25, kLocalInputCapacity}}));
  EXPECT_EQ(restarted.baseline_metadata(),
            (PartitionBaselineMetadata{assignment(), identity(), 20, 24}));
  EXPECT_FALSE(restarted.next_commit_offset().has_value());
}

TEST(PartitionReplayCoordinatorTest, RejectsARetainedBatchWithAnOffsetGap) {
  auto restarted = coordinator();
  const RetainedRecordBatchReader reader = [](std::int64_t, std::int64_t, std::size_t) {
    return std::vector<AssignedCommandRecord>{
        open_record(kGapFirstRecordOffset),
        order_record(
            kGapSecondRecordOffset,
            "0198a001-0000-7000-8000-000000000004",
            "0198a001-0000-7000-8000-000000000014",
            simplematch::common::v2::SIDE_SELL)};
  };

  EXPECT_EQ(
      restarted.recover(
          PartitionBaselineMetadata{assignment(), identity(), 20, 21}, 20, reader),
      PartitionReplayResult::kRetentionInsufficient);
  EXPECT_EQ(restarted.status().state, PartitionSessionState::kFailedClosed);
  EXPECT_EQ(restarted.status().reason, "MATCHING_REPLAY_RETENTION_GAP");
  EXPECT_EQ(restarted.status().highest_contiguous_completed_offset, 20);
  EXPECT_FALSE(restarted.baseline_metadata().has_value());
}

TEST(PartitionReplayCoordinatorTest,
     RejectsOversizedBatchBeforeProcessingAnyRecordInIt) {
  auto restarted = coordinator();
  const RetainedRecordBatchReader reader = [](std::int64_t first, std::int64_t,
                                              std::size_t) {
    if (first == kOversizeFirstOffset) {
      return std::vector<AssignedCommandRecord>{open_record(kOversizeFirstOffset)};
    }
    // The second requested range is [21, 22); both records would otherwise
    // be valid duplicate commands, but the response exceeds that range.
    return std::vector<AssignedCommandRecord>{open_record(kOversizeSecondOffset), open_record(kOversizeThirdOffset)};
  };

  EXPECT_EQ(restarted.recover(
                PartitionBaselineMetadata{assignment(), identity(), 20, 21}, 20,
                reader),
            PartitionReplayResult::kFailedClosed);
  EXPECT_EQ(restarted.status().reason,
            "MATCHING_REPLAY_BATCH_CAPACITY_EXCEEDED");
  EXPECT_EQ(restarted.status().highest_contiguous_completed_offset, 20);
  EXPECT_FALSE(restarted.baseline_metadata().has_value());
}

TEST(PartitionReplayCoordinatorTest,
     MissingThreadedExecutionStepPrecedesOwnershipAndReaderChecks) {
  const auto permit = ready_permit();
  auto restarted = coordinator(permit);
  ASSERT_FALSE(permit->confirm_renewal(
      PartitionOwnershipIdentity{0, "foreign-pod", "2026-08-11-regular"}, {}));

  EXPECT_EQ(restarted.recover_threaded(
                PartitionBaselineMetadata{assignment(), identity(), 20, 20}, 20,
                {}, {}),
            PartitionReplayResult::kFailedClosed);
  EXPECT_EQ(restarted.status().reason,
            "MATCHING_REPLAY_EXECUTION_STEP_MISSING");
}

ThreadedRecoveryStepResult complete_recovery_command(
    PartitionReplayCoordinator& coordinator) {
  const auto processed = coordinator.runtime().process_one();
  EXPECT_EQ(processed, MatchingRuntimeStep::kProcessed);
  return processed == MatchingRuntimeStep::kProcessed &&
                 coordinator.drain_threaded_outputs() ==
                     PartitionReplayResult::kAccepted
             ? ThreadedRecoveryStepResult::kCompleted
             : ThreadedRecoveryStepResult::kStopped;
}

TEST(PartitionReplayCoordinatorTest,
     ThreadedRecoverySkipsExecutionStepForDuplicateCommands) {
  auto restarted = coordinator();
  const RetainedRecordBatchReader reader = [](std::int64_t, std::int64_t,
                                              std::size_t) {
    return std::vector<AssignedCommandRecord>{open_record(kRetainedFirstOffset), open_record(kRetainedSecondOffset)};
  };
  std::size_t execution_calls = 0;
  const ThreadedRecoveryStep execution = [&] {
    ++execution_calls;
    return complete_recovery_command(restarted);
  };

  ASSERT_EQ(restarted.recover_threaded(
                PartitionBaselineMetadata{assignment(), identity(), 20, 21}, 20,
                reader, execution),
            PartitionReplayResult::kRecovered);
  EXPECT_EQ(execution_calls, 1U);
  EXPECT_EQ(restarted.baseline_metadata(),
            (PartitionBaselineMetadata{assignment(), identity(), 20, 21}));
  EXPECT_FALSE(restarted.next_commit_offset().has_value());
  EXPECT_FALSE(restarted.next_unacknowledged_publication().has_value());
}

TEST(PartitionReplayCoordinatorTest,
     RejectsPrematureRecoverySuccessWithoutRestoringWatermark) {
  static_assert(
      !std::is_constructible_v<ThreadedRecoveryStep, decltype([] {
                                 return PartitionReplayResult::kRecovered;
                               })>);
  constexpr std::int64_t kOpenOffset = 20;
  auto restarted = coordinator();
  const RetainedRecordBatchReader reader = [](std::int64_t, std::int64_t,
                                              std::size_t) {
    return std::vector<AssignedCommandRecord>{open_record(kOpenOffset)};
  };

  EXPECT_EQ(restarted.recover_threaded(
                PartitionBaselineMetadata{.assignment = assignment(),
                                          .identity = identity(),
                                          .open_barrier_offset = kOpenOffset,
                                          .committed_offset = kOpenOffset},
                kOpenOffset, reader,
                [] { return ThreadedRecoveryStepResult::kCompleted; }),
            PartitionReplayResult::kFailedClosed);
  EXPECT_EQ(restarted.status().state, PartitionSessionState::kFailedClosed);
  EXPECT_EQ(restarted.status().reason, "MATCHING_REPLAY_INCOMPLETE");
  EXPECT_FALSE(
      restarted.status().highest_contiguous_completed_offset.has_value());
  EXPECT_FALSE(restarted.baseline_metadata().has_value());
}

TEST(PartitionReplayCoordinatorTest,
     StoppedRecoveryStepPreservesCompletedPrefixWithoutRestoringWatermark) {
  constexpr std::int64_t kOpenOffset = 20;
  constexpr std::int64_t kLastOffset = 21;
  auto restarted = coordinator();
  const RetainedRecordBatchReader reader = [](std::int64_t, std::int64_t,
                                              std::size_t) {
    return std::vector<AssignedCommandRecord>{
        open_record(kOpenOffset),
        order_record(kLastOffset, "0198a001-0000-7000-8000-000000000004",
                     "0198a001-0000-7000-8000-000000000014",
                     simplematch::common::v2::SIDE_SELL)};
  };
  std::size_t execution_calls = 0;
  const ThreadedRecoveryStep execution = [&] {
    if (++execution_calls != 1U) {
      return ThreadedRecoveryStepResult::kStopped;
    }
    return complete_recovery_command(restarted);
  };
  EXPECT_EQ(restarted.recover_threaded(
                PartitionBaselineMetadata{.assignment = assignment(),
                                          .identity = identity(),
                                          .open_barrier_offset = kOpenOffset,
                                          .committed_offset = kLastOffset},
                kOpenOffset, reader, execution),
            PartitionReplayResult::kFailedClosed);
  EXPECT_EQ(restarted.status().reason, "MATCHING_REPLAY_EXECUTION_STEP_FAILED");
  EXPECT_EQ(restarted.status().highest_contiguous_completed_offset,
            kOpenOffset);
  EXPECT_FALSE(restarted.baseline_metadata().has_value());
  EXPECT_FALSE(restarted.next_unacknowledged_publication().has_value());
}

TEST(PartitionReplayCoordinatorTest,
     RecoveryCompletionUsesFixedValidatedCoordinates) {
  static constexpr std::int64_t kOpenOffset = 20;
  auto restarted = coordinator();
  PartitionBaselineMetadata baseline{.assignment = assignment(),
                                     .identity = identity(),
                                     .open_barrier_offset = kOpenOffset,
                                     .committed_offset = kOpenOffset};
  const auto expected = baseline;
  const RetainedRecordBatchReader reader =
      [&baseline](std::int64_t, std::int64_t, std::size_t) {
        baseline.committed_offset = kOpenOffset + 1;
        return std::vector<AssignedCommandRecord>{open_record(kOpenOffset)};
      };

  EXPECT_EQ(restarted.recover(baseline, kOpenOffset, reader),
            PartitionReplayResult::kRecovered);
  EXPECT_EQ(restarted.baseline_metadata(), expected);
  EXPECT_FALSE(restarted.next_commit_offset().has_value());
}

TEST(PartitionReplayCoordinatorTest,
     ReplaysThroughLastRepresentableExclusiveEnd) {
  auto restarted = coordinator();
  static constexpr auto kEnd = std::numeric_limits<std::int64_t>::max();
  const RetainedRecordBatchReader reader =
      [](std::int64_t first, std::int64_t end, std::size_t capacity) {
        EXPECT_EQ(first, kEnd - 1);
        EXPECT_EQ(end, kEnd);
        EXPECT_EQ(capacity, kLocalInputCapacity);
        return std::vector<AssignedCommandRecord>{open_record(kEnd - 1)};
      };

  ASSERT_EQ(
      restarted.recover(PartitionBaselineMetadata{assignment(), identity(),
                                                  kEnd - 1, kEnd - 1},
                        kEnd - 1, reader),
      PartitionReplayResult::kRecovered);
  EXPECT_EQ(restarted.baseline_metadata(),
            (PartitionBaselineMetadata{assignment(), identity(), kEnd - 1,
                                       kEnd - 1}));
  EXPECT_FALSE(restarted.next_commit_offset().has_value());
}

TEST(PartitionReplayCoordinatorTest,
     RejectsUnrepresentableReplayEndWithoutReading) {
  auto restarted = coordinator();
  constexpr auto kEnd = std::numeric_limits<std::int64_t>::max();
  const RetainedRecordBatchReader reader = [](std::int64_t, std::int64_t,
                                              std::size_t) {
    ADD_FAILURE() << "Invalid range must not read retained records";
    return std::vector<AssignedCommandRecord>{};
  };

  EXPECT_EQ(
      restarted.recover(
          PartitionBaselineMetadata{assignment(), identity(), kEnd - 1, kEnd},
          kEnd - 1, reader),
      PartitionReplayResult::kRetentionInsufficient);
  EXPECT_EQ(restarted.status().reason, "MATCHING_REPLAY_RANGE_INVALID");
}

class ScopedBaselineFixture final {
public:
  ScopedBaselineFixture() {
    const auto root = std::filesystem::temp_directory_path();
    const auto unique_prefix = std::to_string(
        std::chrono::steady_clock::now().time_since_epoch().count());
    constexpr auto kDirectoryCreationAttempts = 32;
    for (int attempt = 0; attempt < kDirectoryCreationAttempts; ++attempt) {
      auto candidate = root / ("simplematch-baseline-" + unique_prefix + "-" +
                               std::to_string(attempt));
      if (std::filesystem::create_directory(candidate)) {
        directory_ = std::move(candidate);
        return;
      }
    }
    throw std::runtime_error("cannot create isolated baseline test directory");
  }

  ~ScopedBaselineFixture() {
    std::error_code ignored;
    std::filesystem::remove(file(), ignored);
    std::filesystem::remove(directory_, ignored);
  }

  ScopedBaselineFixture(const ScopedBaselineFixture &) = delete;
  ScopedBaselineFixture &operator=(const ScopedBaselineFixture &) = delete;
  ScopedBaselineFixture(ScopedBaselineFixture&&) = delete;
  ScopedBaselineFixture& operator=(ScopedBaselineFixture&&) = delete;

  [[nodiscard]] std::filesystem::path file() const { return directory_ / "metadata.json"; }

private:
  std::filesystem::path directory_;
};

TEST(PartitionReplayCoordinatorTest, PersistsOnlyBoundedBaselineCoordinatesOnThePvc) {
  const ScopedBaselineFixture fixture;
  PvcBaselineMetadataStore const store(fixture.file().string());
  const PartitionBaselineMetadata expected{.assignment = assignment(),
                                           .identity = identity(),
                                           .open_barrier_offset = 100,
                                           .committed_offset = 150};

  store.save(expected);

  EXPECT_EQ(store.load(), expected);
}

TEST(PartitionReplayCoordinatorTest, PinsLocalTopologyInRetainedBaselineMetadata) {
  const ScopedBaselineFixture fixture;
  const auto path = fixture.file();
  const PvcBaselineMetadataStore store(path.string());
  const PartitionBaselineMetadata local{
      .assignment = {.topic = "matching.commands",
                     .partition = kLocalLastPartition,
                     .profile = MatchingTopologyProfile::kLocalFiveFourHundred},
      .identity = identity(),
      .open_barrier_offset = kLocalOpenOffset,
      .committed_offset = kLocalTradeOffset};

  store.save(local);
  EXPECT_EQ(store.load(), local);
  nlohmann::json encoded;
  {
    std::ifstream input(path);
    ASSERT_TRUE(input.good());
    input >> encoded;
  }
  EXPECT_EQ(encoded.at("topologyProfile"), "LOCAL_5_400");

  encoded["topologyProfile"] = "UNKNOWN_PROFILE";
  {
    std::ofstream output(path, std::ios::trunc);
    ASSERT_TRUE(output.good());
    output << encoded.dump() << '\n';
  }
  EXPECT_THROW((void)store.load(), std::runtime_error);

  encoded["topologyProfile"] = "LOCAL_5_400";
  encoded["partition"] = kLocalPartitionCount;
  {
    std::ofstream output(path, std::ios::trunc);
    ASSERT_TRUE(output.good());
    output << encoded.dump() << '\n';
  }
  EXPECT_THROW((void)store.load(), std::runtime_error);
}

TEST(PartitionReplayCoordinatorTest, RejectsBaselineWithoutExplicitTopology) {
  const ScopedBaselineFixture fixture;
  const auto path = fixture.file();
  const PvcBaselineMetadataStore store(path.string());
  const PartitionBaselineMetadata standard{
      .assignment = assignment(),
      .identity = identity(),
      .open_barrier_offset = kLocalOpenOffset,
      .committed_offset = kLocalTradeOffset};
  store.save(standard);

  nlohmann::json encoded;
  {
    std::ifstream input(path);
    ASSERT_TRUE(input.good());
    input >> encoded;
  }
  encoded.erase("topologyProfile");
  {
    std::ofstream output(path, std::ios::trunc);
    ASSERT_TRUE(output.good());
    output << encoded.dump() << '\n';
  }
  EXPECT_THROW((void)store.load(), std::runtime_error);
}

TEST(PartitionReplayCoordinatorTest, RejectsUndersizedLocalPendingPublicationCapacity) {
  EXPECT_THROW((void)local_coordinator(kLocalPendingPublicationCapacity - 1),
               std::invalid_argument);
}

TEST(PartitionReplayCoordinatorTest, ReportsConfiguredLocalPendingPublicationCapacity) {
  const auto local = local_coordinator();
  EXPECT_EQ(local.status().maximum_pending_publications,
            kLocalPendingPublicationCapacity);
}

std::vector<AssignedCommandRecord> local_retained_records() {
  auto local_open = open_record(kLocalOpenOffset);
  local_open.assignment = local_assignment();
  simplematch::matching::runtime::v1::MatchingCommand open_wire;
  if (!open_wire.ParseFromString(local_open.value)) {
    throw std::logic_error("invalid local retained Open Barrier fixture");
  }
  open_wire.mutable_open_barrier()->set_expected_partition_count(
      kLocalPartitionCount);
  local_open.value = open_wire.SerializeAsString();
  auto local_sell = order_record(
      kLocalRestingOffset, "0198a001-0000-7000-8000-000000000002",
      "0198a001-0000-7000-8000-000000000012",
      simplematch::common::v2::SIDE_SELL);
  local_sell.assignment = local_assignment();
  return {std::move(local_open), std::move(local_sell)};
}

void expect_local_replay_without_new_commits(
    const PartitionReplayCoordinator& replay) {
  EXPECT_EQ(replay.status().state, PartitionSessionState::kOpen);
  EXPECT_EQ(replay.status().highest_contiguous_completed_offset,
            kLocalRestingOffset);
  EXPECT_FALSE(replay.next_unacknowledged_publication().has_value());
  EXPECT_FALSE(replay.next_commit_offset().has_value());
}

std::size_t acknowledge_local_trade_publications(
    PartitionReplayCoordinator& replay) {
  std::size_t publication_count = 0;
  while (const auto publication = replay.next_unacknowledged_publication()) {
    EXPECT_EQ(publication->source_input_offset, kLocalTradeOffset);
    EXPECT_EQ(replay.acknowledge_published(
                  publication->source_input_offset, publication->output_index),
              PartitionReplayResult::kAccepted);
    ++publication_count;
  }
  return publication_count;
}

TEST(PartitionReplayCoordinatorTest,
     LocalRetainedReplayRestoresCommittedNextAndRequiresNewOutputAck) {
  auto restarted = local_coordinator();
  const auto retained = local_retained_records();
  const PartitionBaselineMetadata baseline{
      .assignment = local_assignment(),
      .identity = identity(),
      .open_barrier_offset = kLocalOpenOffset,
      .committed_offset = kLocalRestingOffset};

  ASSERT_EQ(restarted.recover(baseline, kLocalOpenOffset, retained),
            PartitionReplayResult::kRecovered);
  EXPECT_EQ(restarted.baseline_metadata(), baseline);
  expect_local_replay_without_new_commits(restarted);

  auto buy = order_record(
      kLocalTradeOffset, "0198a001-0000-7000-8000-000000000003",
      "0198a001-0000-7000-8000-000000000013",
      simplematch::common::v2::SIDE_BUY);
  buy.assignment = local_assignment();
  ASSERT_EQ(restarted.ingest(buy), PartitionReplayResult::kAccepted);
  EXPECT_FALSE(restarted.next_commit_offset().has_value());
  EXPECT_GT(acknowledge_local_trade_publications(restarted), 0U);
  EXPECT_EQ(restarted.next_commit_offset(), kLocalTradeOffset + 1);
}

TEST(PartitionReplayCoordinatorTest, RejectsBaselineNumbersThatNarrowOrTruncate) {
  const ScopedBaselineFixture fixture;
  const auto path = fixture.file();
  PvcBaselineMetadataStore const store(path.string());
  const PartitionBaselineMetadata expected{.assignment = assignment(),
                                           .identity = identity(),
                                           .open_barrier_offset = 100,
                                           .committed_offset = 150};
  store.save(expected);

  nlohmann::json valid;
  {
    std::ifstream input(path);
    ASSERT_TRUE(input.good());
    input >> valid;
  }
  ASSERT_EQ(store.load(), expected);

  for (const auto &[field, malformed] :
       std::vector<std::pair<std::string, nlohmann::json>>{
           {"partition", std::uint64_t{4'294'967'296ULL}},
           {"partition", std::int64_t{-4'294'967'296LL}},
           {"partition", 0.0},
           {"commandSchemaVersion", std::uint64_t{4'294'967'297ULL}},
           {"eventSchemaVersion", std::uint64_t{4'294'967'297ULL}},
           {"eventIdentityVersion", std::uint64_t{4'294'967'297ULL}},
           {"eventSchemaVersion", 1.0},
           {"openBarrierOffset", 100.5},
           {"committedOffset", 150.5},
           {"openBarrierOffset", std::uint64_t{9'223'372'036'854'775'808ULL}},
           {"committedOffset", std::uint64_t{9'223'372'036'854'775'808ULL}},
           {"committedOffset", std::numeric_limits<std::int64_t>::max()}}) {
    SCOPED_TRACE(field + "=" + malformed.dump());
    auto changed = valid;
    changed[field] = malformed;
    {
      std::ofstream output(path, std::ios::trunc);
      ASSERT_TRUE(output.good());
      output << changed.dump() << '\n';
    }
    EXPECT_THROW((void)store.load(), std::runtime_error);
  }
  EXPECT_THROW(
      store.save(PartitionBaselineMetadata{
          assignment(), identity(), 100, std::numeric_limits<std::int64_t>::max()}),
      std::invalid_argument);
}

TEST(PartitionReplayCoordinatorTest,
     ReportsMissingMetadataFieldWithoutCallingValidJsonMalformed) {
  const ScopedBaselineFixture fixture;
  {
    std::ofstream output(fixture.file(), std::ios::trunc);
    ASSERT_TRUE(output.good());
    output << R"({"partition":0,"topologyProfile":"LOCAL_5_400"})" << '\n';
  }

  const PvcBaselineMetadataStore store(fixture.file().string());
  try {
    static_cast<void>(store.load());
    FAIL() << "A baseline without schema fields must be rejected";
  } catch (const std::runtime_error& failure) {
    const std::string_view diagnostic(failure.what());
    EXPECT_NE(diagnostic.find("commandSchemaVersion"), std::string_view::npos);
    EXPECT_EQ(diagnostic.find("invalid JSON"), std::string_view::npos);
  }
}

class RecordingDirectConsumer final : public DirectPartitionKafkaConsumer {
public:
  void assign(const DirectKafkaPartitionAssignment &assignment) override {
    ++assign_calls_;
    assigned_ = assignment;
  }

  std::optional<AssignedCommandRecord> poll() override {
    ++poll_calls_;
    return std::nullopt;
  }

  void commit_synchronously(std::int64_t next_offset) override {
    ++commit_calls_;
    committed_offset_ = next_offset;
  }

  [[nodiscard]] int assign_calls() const noexcept { return assign_calls_; }
  [[nodiscard]] int poll_calls() const noexcept { return poll_calls_; }
  [[nodiscard]] int commit_calls() const noexcept { return commit_calls_; }

 private:
  int assign_calls_{};
  int poll_calls_{};
  int commit_calls_{};
  std::optional<DirectKafkaPartitionAssignment> assigned_;
  std::optional<std::int64_t> committed_offset_;
};

TEST(PartitionReplayCoordinatorTest, DoesNotAssignOrPollWhenThePermitIsSelfFenced) {
  const auto permit = ready_permit();
  auto runtime = coordinator(permit);
  RecordingDirectConsumer consumer;
  DirectPartitionRuntimeDriver driver(consumer, runtime);

  EXPECT_FALSE(permit->confirm_renewal(
      PartitionOwnershipIdentity{0, "foreign-pod", "2026-08-11-regular"}, {}));

  EXPECT_FALSE(driver.start());
  EXPECT_EQ(driver.poll_once(), PartitionReplayResult::kOwnershipDenied);
  EXPECT_FALSE(driver.commit_completed_synchronously());
  EXPECT_EQ(consumer.assign_calls(), 0);
  EXPECT_EQ(consumer.poll_calls(), 0);
  EXPECT_EQ(consumer.commit_calls(), 0);
}

TEST(PartitionReplayCoordinatorTest, DoesNotReleasePendingPublicationWhenThePermitIsSelfFenced) {
  const auto permit = ready_permit();
  auto runtime = coordinator(permit);
  ASSERT_EQ(runtime.ingest(open_record(10)), PartitionReplayResult::kAccepted);
  ASSERT_TRUE(runtime.acknowledge_commit(11));
  ASSERT_EQ(
      runtime.ingest(order_record(
          11,
          "0198a001-0000-7000-8000-000000000006",
          "0198a001-0000-7000-8000-000000000016",
          simplematch::common::v2::SIDE_SELL)),
      PartitionReplayResult::kAccepted);
  ASSERT_TRUE(runtime.next_unacknowledged_publication().has_value());

  EXPECT_FALSE(permit->confirm_renewal(
      PartitionOwnershipIdentity{0, "foreign-pod", "2026-08-11-regular"}, {}));

  EXPECT_FALSE(runtime.next_unacknowledged_publication().has_value());
  EXPECT_EQ(runtime.continue_processing(), PartitionReplayResult::kOwnershipDenied);
  EXPECT_EQ(runtime.status().ownership.state, PartitionOwnershipState::kSelfFenced);
}

TEST(PartitionReplayCoordinatorTest,
     LateAsyncDeliveryAndSubmitCannotAdvanceOffsetAfterOwnershipLoss) {
  const auto permit = ready_permit();
  auto runtime = coordinator(permit);
  ASSERT_EQ(runtime.ingest(open_record(10)), PartitionReplayResult::kAccepted);
  ASSERT_TRUE(runtime.acknowledge_commit(11));
  ASSERT_EQ(
      runtime.ingest(order_record(11, "0198a001-0000-7000-8000-000000000006",
                                  "0198a001-0000-7000-8000-000000000016",
                                  simplematch::common::v2::SIDE_SELL)),
      PartitionReplayResult::kAccepted);

  const auto publication_id = runtime.publication_id_for(11, 0);
  ASSERT_TRUE(publication_id.has_value());
  ASSERT_EQ(runtime.mark_publication_submitted(11, 0, test_support::checked_optional(publication_id)),
            PartitionReplayResult::kAccepted);
  ASSERT_FALSE(runtime.next_commit_offset().has_value());

  EXPECT_FALSE(permit->confirm_renewal(
      PartitionOwnershipIdentity{0, "foreign-pod", "2026-08-11-regular"}, {}));
  EXPECT_EQ(runtime.acknowledge_published(
                test_support::checked_optional(publication_id), MatchingPublicationDelivery::kPersisted),
            PartitionReplayResult::kOwnershipDenied);
  EXPECT_EQ(runtime.mark_publication_submitted(11, 0, test_support::checked_optional(publication_id)),
            PartitionReplayResult::kOwnershipDenied);
  EXPECT_FALSE(runtime.next_commit_offset().has_value());
  EXPECT_EQ(runtime.status().pending_publication_count, 1U);
}

TEST(PartitionReplayCoordinatorTest, DoesNotScanRetainedRecordsWhenThePermitIsSelfFenced) {
  const auto permit = ready_permit();
  auto runtime = coordinator(permit);
  const std::vector<AssignedCommandRecord> retained{{assignment(), 10, "", "not-a-command"}};

  EXPECT_FALSE(permit->confirm_renewal(
      PartitionOwnershipIdentity{0, "foreign-pod", "2026-08-11-regular"}, {}));

  EXPECT_EQ(
      runtime.recover_from_retained_records(10, 10, retained),
      PartitionReplayResult::kOwnershipDenied);
}

TEST(PartitionReplayCoordinatorTest, RechecksOwnershipAfterRetainedDiscovery) {
  constexpr std::int64_t kOpenOffset = 20;
  const auto permit = ready_permit();
  auto restarted = coordinator(permit);
  std::size_t reads = 0;
  const RetainedRecordBatchReader reader = [&](std::int64_t, std::int64_t,
                                               std::size_t) {
    ++reads;
    EXPECT_FALSE(permit->confirm_renewal(
        PartitionOwnershipIdentity{0, "foreign-pod", "2026-08-11-regular"},
        {}));
    return std::vector<AssignedCommandRecord>{open_record(kOpenOffset)};
  };
  EXPECT_EQ(
      restarted.recover_from_retained_batches(kOpenOffset, kOpenOffset, reader),
      PartitionReplayResult::kOwnershipDenied);
  EXPECT_EQ(reads, 1U);
  EXPECT_FALSE(
      restarted.status().highest_contiguous_completed_offset.has_value());
}

} // namespace
} // namespace simplematch::matching
