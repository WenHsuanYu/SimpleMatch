#include "simplematch/matching/runtime/partition_replay_coordinator.hpp"

#include <gtest/gtest.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "simplematch/v1/common.pb.h"
#include "simplematch/v1/matching.pb.h"
#include "simplematch/matching/config/matching_topology_profile.hpp"
#include "simplematch/matching/core/deterministic_matching_core.hpp"
#include "simplematch/matching/runtime/matching_runtime.hpp"

#include "matching_test_support.hpp"
#include "sha256_failure_scope.hpp"

namespace simplematch::matching {
namespace {
constexpr int kFixtureExpectedPartitionCount = 5;
constexpr int kConflictingBarrierOffset = 11;
constexpr int kConflictingEventSchemaVersion = 2;

constexpr auto kFixtureRestingPerSide = 8;
constexpr auto kFixtureQuantityShares = 100;
constexpr auto kFixtureLimitPriceUnits = 1'000'000;
constexpr std::size_t kLocalInputCapacity = 1'024;
constexpr std::size_t kLocalOutputCapacity = 32;
constexpr std::size_t kLocalDistinctCommandCapacity = 1'000'000;
constexpr std::size_t kLocalPendingPublicationCapacity = 17;
constexpr std::int64_t kLocalOpenOffset = 10;
constexpr std::int64_t kLocalRestingOffset = 11;

constexpr std::string_view kArtifactIdentity =
    "2026-08-11:559b20a59b27576d983eb1b45737f9714c9a3b21f44c2bfb119cf0190f12a2e2";
constexpr std::string_view kImageDigest =
    "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

DirectKafkaPartitionAssignment assignment() {
  return {.topic = "matching.commands", .partition = 0};
}

DirectKafkaPartitionAssignment local_assignment() {
  auto result = assignment();
  result.profile = MatchingTopologyProfile::kFivePartitions;
  return result;
}

PinnedMatchingIdentity identity() {
  return {.artifact_identity = std::string(kArtifactIdentity),
          .trading_session_id = "2026-08-11-regular",
          .routing_algorithm_version = "stable-least-loaded-v1",
          .matching_image_digest = std::string(kImageDigest),
          .command_schema_version = 1,
          .event_schema_version = 1};
}


CoreInstrument instrument() {
  return test_support::checked_optional(CoreInstrument::create("XTAI", "2330"));
}

std::unique_ptr<DeterministicMatchingCore> core() {
  return std::make_unique<DeterministicMatchingCore>(
      std::vector<CoreInstrument>{instrument()}, kFixtureRestingPerSide, 0);
}

PartitionReplayCoordinator coordinator() {
  return {assignment(),
          identity(),

          core(),
          kLocalInputCapacity,
          kLocalDistinctCommandCapacity};
}

PartitionReplayCoordinator local_coordinator() {
  return {local_assignment(),
          identity(),

          std::make_unique<DeterministicMatchingCore>(
              std::vector<CoreInstrument>{instrument()}, kFixtureRestingPerSide,
              0, MatchingTopologyProfile::kFivePartitions),
          kLocalInputCapacity,
          kLocalDistinctCommandCapacity};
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
  command.mutable_open_barrier()->set_expected_partition_count(kFixtureExpectedPartitionCount);
  command.mutable_open_barrier()->set_event_schema_version(1);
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
    simplematch::v1::Side side) {
  auto command = base_command(command_id);
  auto *order = command.mutable_new_order();
  order->set_order_id(std::string(order_id));
  order->set_account_id("0198a001-0000-7000-8000-0000000000aa");
  order->mutable_instrument()->set_venue_mic("XTAI");
  order->mutable_instrument()->set_symbol("2330");
  order->set_side(side);
  order->set_quantity_shares(kFixtureQuantityShares);
  order->set_limit_price_units(kFixtureLimitPriceUnits);
  order->set_order_type(simplematch::v1::ORDER_TYPE_LIMIT);
  order->set_time_in_force(simplematch::v1::TIME_IN_FORCE_ROD);
  return {.assignment = assignment(),
          .offset = offset,
          .key = command.header().command_id(),
          .value = command.SerializeAsString()};
}

TEST(PartitionReplayCoordinatorTest, InvalidCommandReasonSurvivesTerminalFailure) {
  const auto unknown = base_command("0198a001-0000-7000-8000-000000000002");
  constexpr auto reason = "MATCHING_COMMAND_DECODE_INVALID_COMMAND";
  auto runtime = coordinator();
  ASSERT_EQ(runtime.ingest(open_record(kLocalOpenOffset)), PartitionReplayResult::kAccepted);
  ASSERT_TRUE(runtime.acknowledge_atomic_commit(kLocalOpenOffset));
  const AssignedCommandRecord record{
      .assignment = assignment(), .offset = kLocalRestingOffset,
      .key = unknown.header().command_id(), .value = unknown.SerializeAsString()};

  EXPECT_EQ(runtime.ingest_for_threaded_writer(record), PartitionReplayResult::kFailedClosed);
  EXPECT_EQ(runtime.status().reason, reason);
  EXPECT_EQ(runtime.status().state, PartitionSessionState::kFailedClosed);
  EXPECT_EQ(runtime.status().pending_input_count, 0U);
  EXPECT_EQ(runtime.runtime().input_size(), 0U);
  EXPECT_FALSE(runtime.sealed_atomic_command().has_value());
  EXPECT_FALSE(runtime.status().next_commit_offset.has_value());

  runtime.record_runtime_failure("secondary terminal failure");
  EXPECT_EQ(runtime.status().reason, reason);
}

TEST(PartitionReplayCoordinatorTest, DigestFailureRejectsInputBeforeAdmission) {
  auto runtime = coordinator();
  ASSERT_EQ(runtime.ingest(open_record(10)), PartitionReplayResult::kAccepted);
  ASSERT_TRUE(runtime.acknowledge_atomic_commit(10));
  const auto record = order_record(
      11, "0198a001-0000-7000-8000-000000000002",
      "0198a001-0000-7000-8000-000000000012", simplematch::v1::SIDE_BUY);

  const test_support::UnavailableSha256 unavailable;
  EXPECT_EQ(runtime.ingest_for_threaded_writer(record), PartitionReplayResult::kFailedClosed);
  EXPECT_EQ(runtime.status().state, PartitionSessionState::kFailedClosed);
  EXPECT_EQ(runtime.status().reason, "MATCHING_COMMAND_FINGERPRINT_FAILED");
  EXPECT_EQ(runtime.status().pending_input_count, 0U);
  EXPECT_EQ(runtime.runtime().input_size(), 0U);
  EXPECT_FALSE(runtime.sealed_atomic_command().has_value());
  EXPECT_FALSE(runtime.status().next_commit_offset.has_value());
  EXPECT_FALSE(runtime.acknowledge_atomic_commit(11));
  EXPECT_EQ(runtime.status().highest_contiguous_completed_offset, 10);
}

TEST(PartitionReplayCoordinatorTest, RequiresOnePinnedOpenBarrierBeforeOrders) {
  auto runtime = coordinator();

  EXPECT_EQ(
      runtime.ingest(order_record(
          10,
          "0198a001-0000-7000-8000-000000000002",
          "0198a001-0000-7000-8000-000000000012",
          simplematch::v1::SIDE_BUY)),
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
  EXPECT_FALSE(runtime.status().next_commit_offset.has_value());
  EXPECT_FALSE(runtime.acknowledge_atomic_commit(10));
}

TEST(PartitionReplayCoordinatorTest,
     LateOpenBarrierEndMarkerCannotReviveRuntimeFailure) {
  auto runtime = coordinator();
  ASSERT_EQ(runtime.ingest_for_threaded_writer(open_record(10)),
            PartitionReplayResult::kAccepted);
  ASSERT_EQ(runtime.runtime().process_one(), MatchingRuntimeResult{MatchingRuntimeStep::kProcessed});

  runtime.record_runtime_failure("MATCHING_TEST_TERMINAL_FAILURE");

  EXPECT_EQ(runtime.drain_threaded_outputs(),
            PartitionReplayResult::kFailedClosed);
  EXPECT_EQ(runtime.status().state, PartitionSessionState::kFailedClosed);
  EXPECT_EQ(runtime.status().reason, "MATCHING_TEST_TERMINAL_FAILURE");
  EXPECT_FALSE(runtime.status().next_commit_offset.has_value());
  EXPECT_FALSE(runtime.acknowledge_atomic_commit(10));
}

TEST(PartitionReplayCoordinatorTest,
     LateCloseBarrierEndMarkerCannotReviveRuntimeFailure) {
  auto runtime = coordinator();
  ASSERT_EQ(runtime.ingest(open_record(10)), PartitionReplayResult::kAccepted);
  ASSERT_TRUE(runtime.acknowledge_atomic_commit(10));
  ASSERT_EQ(runtime.ingest_for_threaded_writer(close_record(11)),
            PartitionReplayResult::kAccepted);
  ASSERT_EQ(runtime.runtime().process_one(), MatchingRuntimeResult{MatchingRuntimeStep::kProcessed});

  runtime.record_runtime_failure("MATCHING_TEST_TERMINAL_FAILURE");

  EXPECT_EQ(runtime.drain_threaded_outputs(),
            PartitionReplayResult::kFailedClosed);
  EXPECT_EQ(runtime.status().state, PartitionSessionState::kFailedClosed);
  EXPECT_EQ(runtime.status().reason, "MATCHING_TEST_TERMINAL_FAILURE");
  EXPECT_FALSE(runtime.status().next_commit_offset.has_value());
  EXPECT_FALSE(runtime.acknowledge_atomic_commit(11));
}

TEST(PartitionReplayCoordinatorTest, AtomicZeroOutputAndDuplicateWaitForBrokerCommit) {
  auto runtime = coordinator();
  ASSERT_EQ(runtime.ingest(open_record(10)), PartitionReplayResult::kAccepted);
  const auto first = runtime.sealed_atomic_command();
  ASSERT_TRUE(first.has_value());
  EXPECT_EQ(test_support::checked_optional(first).source_offset, 10);
  EXPECT_TRUE(test_support::checked_optional(first).outputs.empty());
  EXPECT_EQ(runtime.status().state, PartitionSessionState::kAwaitingOpen);
  EXPECT_FALSE(runtime.status().next_commit_offset);
  EXPECT_FALSE(runtime.status().highest_contiguous_completed_offset);
  EXPECT_EQ(runtime.status().pending_input_count, 1U);
  EXPECT_EQ(runtime.ingest(open_record(11)), PartitionReplayResult::kInputBackpressured);
  EXPECT_FALSE(runtime.acknowledge_atomic_commit(11));
  EXPECT_EQ(runtime.status().pending_input_count, 1U);
  ASSERT_TRUE(runtime.acknowledge_atomic_commit(10));
  EXPECT_EQ(runtime.status().pending_input_count, 0U);
  EXPECT_EQ(runtime.status().state, PartitionSessionState::kOpen);
  EXPECT_FALSE(runtime.sealed_atomic_command());
  EXPECT_FALSE(runtime.status().next_commit_offset);
  EXPECT_EQ(runtime.status().highest_contiguous_completed_offset, 10);

  ASSERT_EQ(runtime.ingest(open_record(11)), PartitionReplayResult::kDuplicate);
  const auto duplicate = runtime.sealed_atomic_command();
  ASSERT_TRUE(duplicate.has_value());
  EXPECT_EQ(test_support::checked_optional(duplicate).source_offset, 11);
  EXPECT_TRUE(test_support::checked_optional(duplicate).outputs.empty());
  EXPECT_EQ(runtime.runtime().input_size(), 0U);
  EXPECT_EQ(runtime.status().highest_contiguous_completed_offset, 10);
  EXPECT_FALSE(runtime.status().next_commit_offset);
  EXPECT_EQ(runtime.status().pending_input_count, 1U);
  ASSERT_TRUE(runtime.acknowledge_atomic_commit(11));
  EXPECT_EQ(runtime.status().pending_input_count, 0U);
  EXPECT_EQ(runtime.status().highest_contiguous_completed_offset, 11);
}

TEST(PartitionReplayCoordinatorTest, AtomicCloseBarrierRemainsOpenUntilBrokerCommit) {
  auto runtime = coordinator();
  ASSERT_EQ(runtime.ingest(open_record(10)), PartitionReplayResult::kAccepted);
  ASSERT_TRUE(runtime.acknowledge_atomic_commit(10));
  ASSERT_EQ(runtime.ingest(close_record(11)), PartitionReplayResult::kAccepted);
  const auto closing = runtime.sealed_atomic_command();
  ASSERT_TRUE(closing.has_value());
  EXPECT_TRUE(test_support::checked_optional(closing).outputs.empty());
  EXPECT_EQ(runtime.status().state, PartitionSessionState::kOpen);
  EXPECT_EQ(runtime.status().highest_contiguous_completed_offset, 10);
  ASSERT_TRUE(runtime.acknowledge_atomic_commit(11));
  EXPECT_EQ(runtime.status().state, PartitionSessionState::kClosed);
  EXPECT_EQ(runtime.status().highest_contiguous_completed_offset, 11);
}

TEST(PartitionReplayCoordinatorTest, AtomicEventBatchRequiresSealedOutputsAndConfirmedCommit) {
  auto runtime = coordinator();
  ASSERT_EQ(runtime.ingest(open_record(10)), PartitionReplayResult::kAccepted);
  ASSERT_TRUE(runtime.acknowledge_atomic_commit(10));
  ASSERT_EQ(runtime.ingest_for_threaded_writer(order_record(11,
      "0198a001-0000-7000-8000-000000000002",
      "0198a001-0000-7000-8000-000000000012",
      simplematch::v1::SIDE_SELL)), PartitionReplayResult::kAccepted);
  EXPECT_FALSE(runtime.sealed_atomic_command());
  ASSERT_EQ(runtime.runtime().process_one(),
            MatchingRuntimeResult{MatchingRuntimeStep::kProcessed});
  EXPECT_FALSE(runtime.sealed_atomic_command());
  ASSERT_EQ(runtime.drain_threaded_outputs(), PartitionReplayResult::kAccepted);
  const auto batch = runtime.sealed_atomic_command();
  ASSERT_TRUE(batch.has_value());
  const auto& sealed = test_support::checked_optional(batch);
  ASSERT_EQ(sealed.outputs.size(), 1U);
  EXPECT_EQ(sealed.source_offset, 11);
  EXPECT_EQ(sealed.outputs[0].source_input_offset, 11);
  EXPECT_EQ(sealed.outputs[0].output_index, 0);
  EXPECT_FALSE(runtime.status().next_commit_offset);
  EXPECT_EQ(runtime.ingest(close_record(12)), PartitionReplayResult::kInputBackpressured);
  ASSERT_TRUE(runtime.acknowledge_atomic_commit(11));
  EXPECT_EQ(runtime.status().highest_contiguous_completed_offset, 11);
  EXPECT_FALSE(runtime.sealed_atomic_command());
}

TEST(PartitionReplayCoordinatorTest, ReusedCommandIdWithDifferentPayloadFailsClosed) {
  auto runtime = coordinator();
  ASSERT_EQ(runtime.ingest(open_record(10)), PartitionReplayResult::kAccepted);
  ASSERT_TRUE(runtime.acknowledge_atomic_commit(10));

  auto conflicting = open_record(kConflictingBarrierOffset);
  simplematch::v1::matching::MatchingCommand changed;
  ASSERT_TRUE(changed.ParseFromString(conflicting.value));
  changed.mutable_open_barrier()->set_event_schema_version(kConflictingEventSchemaVersion);
  conflicting.value = changed.SerializeAsString();

  EXPECT_EQ(runtime.ingest(conflicting), PartitionReplayResult::kFailedClosed);
  EXPECT_EQ(runtime.status().state, PartitionSessionState::kFailedClosed);
  EXPECT_EQ(runtime.status().reason, "MATCHING_COMMAND_IDENTITY_CONFLICT");
  EXPECT_FALSE(runtime.status().next_commit_offset.has_value());
}

TEST(PartitionReplayCoordinatorTest, DerivesLocalPublicationAndOutputRingCapacities) {
  const auto local = local_coordinator();
  EXPECT_EQ(local.status().maximum_pending_publications,
            kLocalPendingPublicationCapacity);
  EXPECT_EQ(local.runtime().metrics().output_capacity, kLocalOutputCapacity);
}

TEST(PartitionReplayCoordinatorTest, LedgerAppendFailureDoesNotPublishToInputRing) {
  auto runtime = coordinator();
  EXPECT_EQ(
      runtime.ingest_for_threaded_writer(
          open_record(std::numeric_limits<std::int64_t>::max())),
      PartitionReplayResult::kFailedClosed);
  EXPECT_EQ(runtime.status().state, PartitionSessionState::kFailedClosed);
  EXPECT_EQ(runtime.status().reason, "MATCHING_INPUT_LEDGER_APPEND_FAILED");
  EXPECT_EQ(runtime.runtime().input_size(), 0U);
  EXPECT_EQ(runtime.runtime().metrics().input_occupancy, 0U);
}


} // namespace
} // namespace simplematch::matching
