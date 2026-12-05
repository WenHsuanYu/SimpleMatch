#include <gtest/gtest.h>
#include <librdkafka/rdkafkacpp.h>

#include <array>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <limits>
#include <memory>
#include <nlohmann/json.hpp>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "simplematch/matching/config/matching_topology_profile.hpp"
#include "simplematch/matching/runtime/kubernetes_lease_ownership_adapter.hpp"
#include "simplematch/matching/runtime/matching_event_encoder.hpp"
#include "simplematch/matching/runtime/partition_ownership_permit.hpp"
#include "simplematch/matching/runtime/partition_replay_coordinator.hpp"
#include "simplematch/matching/runtime/rdkafka_runtime_adapter.hpp"

#include "matching_test_support.hpp"

namespace simplematch::matching {
namespace {
constexpr int kBeforeFirstObservationDeadlineSeconds = 15;
constexpr int kFirstObservationDeadlineSeconds = 16;
constexpr int kBeforeSecondObservationDeadlineSeconds = 31;
constexpr int kSecondObservationDeadlineSeconds = 32;
constexpr int kInitialClockAdvanceSeconds = 7;
constexpr int kBackwardClockSeconds = 6;
constexpr int kRestartedObservationDeadlineSeconds = 22;
constexpr int kFixtureLeaseDurationSeconds = 15;
constexpr int kTransientFailureAttempts = 3;
constexpr int kFixtureCommittedOffset = 2;
constexpr int kFixtureRecordCount = 2;

constexpr auto kCandidateObservationSeconds = 16;
constexpr auto kForwardWallClockJumpHours = 24;
constexpr auto kTestPermitDeadlineSeconds = 5;
constexpr auto kResolvedCommittedOffset = 42;
constexpr auto kConsumerPollTimeoutMs = 100;
constexpr auto kMaximumPollAttempts = 100;
constexpr std::int32_t kFirstOutOfRangeLocalPartition = 5;
constexpr std::int64_t kTestSourceInputOffset = 10;

class CandidateClock final : public LeaseMonotonicClock {
 public:
  void set(std::chrono::steady_clock::duration elapsed) noexcept {
    elapsed_ = elapsed;
  }
  void set_unavailable(bool value) noexcept { unavailable_ = value; }

  [[nodiscard]] std::optional<std::chrono::steady_clock::time_point> now()
      const noexcept override {
    if (unavailable_) {
      return std::nullopt;
    }
    return std::chrono::steady_clock::time_point(elapsed_);
  }

 private:
  std::chrono::steady_clock::duration elapsed_{};
  bool unavailable_{};
};

TEST(KubernetesLeaseTakeoverTest,
     ForeignHolderRequiresFullLocalObservationAndResetsOnAnyChange) {
  CandidateClock clock;
  detail::ForeignLeaseCandidate candidate(
      clock, std::chrono::seconds(kCandidateObservationSeconds));
  EXPECT_FALSE(candidate.ready("uid-a:rv-5:holder-a"));
  clock.set(std::chrono::seconds(kBeforeFirstObservationDeadlineSeconds));
  EXPECT_FALSE(candidate.ready("uid-a:rv-5:holder-a"));
  clock.set(std::chrono::seconds(kFirstObservationDeadlineSeconds));
  EXPECT_TRUE(candidate.ready("uid-a:rv-5:holder-a"));
  EXPECT_FALSE(candidate.ready("uid-a:rv-6:holder-a"));
  clock.set(std::chrono::seconds(kBeforeSecondObservationDeadlineSeconds));
  EXPECT_FALSE(candidate.ready("uid-a:rv-6:holder-a"));
  clock.set(std::chrono::seconds(kSecondObservationDeadlineSeconds));
  EXPECT_TRUE(candidate.ready("uid-a:rv-6:holder-a"));
  EXPECT_FALSE(candidate.ready("uid-b:rv-1:holder-b"));
}

TEST(KubernetesLeaseTakeoverTest,
     BackwardClockAndObservationGapDiscardCandidateHistory) {
  CandidateClock clock;
  detail::ForeignLeaseCandidate candidate(
      clock, std::chrono::seconds(kCandidateObservationSeconds));
  EXPECT_FALSE(candidate.ready("uid-a:rv-5"));
  clock.set(std::chrono::seconds(kInitialClockAdvanceSeconds));
  EXPECT_FALSE(candidate.ready("uid-a:rv-5"));
  clock.set(std::chrono::seconds(kBackwardClockSeconds));
  EXPECT_FALSE(candidate.ready("uid-a:rv-5"));
  clock.set(std::chrono::seconds(kRestartedObservationDeadlineSeconds));
  EXPECT_TRUE(candidate.ready("uid-a:rv-5"));
  candidate.reset();
  EXPECT_FALSE(candidate.ready("uid-a:rv-5"));
}

TEST(KubernetesLeaseTakeoverTest,
     CompleteObservationChangesAndMissingSamplesRestartWait) {
  using namespace std::chrono_literals;
  CandidateClock clock;
  detail::ForeignLeaseCandidate candidate(clock, 16s);
  const nlohmann::json original = {
      {"metadata", {{"uid", "uid-a"}, {"resourceVersion", "5"}}},
      {"spec",
       {{"holderIdentity", "holder-a"},
        {"leaseDurationSeconds", 15},
        {"renewTime", "2026-01-01T00:00:00Z"}}}};
  auto changed = original;
  changed["spec"]["renewTime"] = "2026-01-01T00:00:01Z";
  const auto first = original.dump();
  const auto second = changed.dump();

  EXPECT_FALSE(candidate.ready(first));
  clock.set(16s);
  EXPECT_FALSE(candidate.ready(second));
  clock.set(32s);
  EXPECT_TRUE(candidate.ready(second));
  EXPECT_FALSE(candidate.ready(""));
  EXPECT_FALSE(candidate.ready(second));
  clock.set(48s);
  clock.set_unavailable(true);
  EXPECT_FALSE(candidate.ready(second));
  clock.set_unavailable(false);
  EXPECT_FALSE(candidate.ready(second));
  clock.set(64s - 1ns);
  EXPECT_FALSE(candidate.ready(second));
  clock.set(64s);
  EXPECT_TRUE(candidate.ready(second));
}

TEST(KubernetesLeaseTakeoverTest,
     LeaseUpdateResponseMustConfirmUidVersionHolderAndPinnedDuration) {
  const nlohmann::json accepted = {
      {"metadata", {{"uid", "lease-uid"}, {"resourceVersion", "1051"}}},
      {"spec",
       {{"holderIdentity", "pod-b"},
        {"leaseDurationSeconds", 15},
        {"renewTime", "2026-01-01T00:00:00.000000Z"}}}};
  EXPECT_TRUE(detail::valid_lease_update_response(
      accepted, "lease-uid", "1050", "pod-b", "2026-01-01T00:00:00.000000Z"));
  auto changed = accepted;
  changed["metadata"]["uid"] = "recreated-lease";
  EXPECT_FALSE(detail::valid_lease_update_response(
      changed, "lease-uid", "1050", "pod-b", "2026-01-01T00:00:00.000000Z"));
  changed = accepted;
  changed["metadata"]["resourceVersion"] = "1050";
  EXPECT_FALSE(detail::valid_lease_update_response(
      changed, "lease-uid", "1050", "pod-b", "2026-01-01T00:00:00.000000Z"));
  changed = accepted;
  changed["spec"]["holderIdentity"] = "pod-a";
  EXPECT_FALSE(detail::valid_lease_update_response(
      changed, "lease-uid", "1050", "pod-b", "2026-01-01T00:00:00.000000Z"));
  changed = accepted;
  changed["spec"]["leaseDurationSeconds"] = 1;
  EXPECT_FALSE(detail::valid_lease_update_response(
      changed, "lease-uid", "1050", "pod-b", "2026-01-01T00:00:00.000000Z"));
  changed = accepted;
  changed["spec"]["renewTime"] = "2026-01-01T00:00:01.000000Z";
  EXPECT_FALSE(detail::valid_lease_update_response(
      changed, "lease-uid", "1050", "pod-b", "2026-01-01T00:00:00.000000Z"));
}

TEST(KubernetesLeaseTakeoverTest,
     ConditionalJsonPatchRejectsCompetingVersionAndRecreatedUid) {
  const nlohmann::json initial = {
      {"metadata", {{"uid", "lease-uid"}, {"resourceVersion", "1050"}}},
      {"spec",
       {{"holderIdentity", "pod-a"},
        {"leaseDurationSeconds", 15},
        {"renewTime", "2026-01-01T00:00:00.000000Z"},
        {"leaseTransitions", 3}}}};
  const auto contender_a = detail::make_conditional_lease_patch(
      "lease-uid", "1050", "pod-a", "pod-b", "2026-01-01T00:00:01.000000Z",
      initial.at("spec"));
  const auto contender_b = detail::make_conditional_lease_patch(
      "lease-uid", "1050", "pod-a", "pod-c", "2026-01-01T00:00:02.000000Z",
      initial.at("spec"));
  ASSERT_EQ(contender_a.at(0).at("op"), "test");
  ASSERT_EQ(contender_a.at(0).at("path"), "/metadata/uid");
  ASSERT_EQ(contender_a.at(1).at("path"), "/metadata/resourceVersion");

  auto winner = initial.patch(contender_a);
  EXPECT_EQ(winner.at("spec").at("holderIdentity"), "pod-b");
  EXPECT_EQ(winner.at("spec").at("leaseDurationSeconds"), 15);
  EXPECT_EQ(winner.at("spec").at("leaseTransitions"), 4);
  winner["metadata"]["resourceVersion"] = "1051";
  EXPECT_THROW(static_cast<void>(winner.patch(contender_b)),
               nlohmann::json::exception);

  auto recreated = initial;
  recreated["metadata"]["uid"] = "new-object-uid";
  EXPECT_THROW(static_cast<void>(recreated.patch(contender_b)),
               nlohmann::json::exception);
}

TEST(KubernetesLeaseTakeoverTest,
     ConditionalJsonPatchPinsDurationAndKeepsTransitionsOnOwnRenewal) {
  const nlohmann::json existing = {{"holderIdentity", "pod-a"},
                                   {"leaseDurationSeconds", 15},
                                   {"renewTime", "2026-01-01T00:00:00.000000Z"},
                                   {"leaseTransitions", 3}};
  const auto patch = detail::make_conditional_lease_patch(
      "lease-uid", "1050", "pod-a", "pod-a", "2026-01-01T00:00:01.000000Z",
      existing);
  EXPECT_EQ(patch.size(), 5U);
  EXPECT_EQ(patch.at(3).at("value"), 15);
  EXPECT_EQ(patch.at(4).at("path"), "/spec/renewTime");
  EXPECT_THROW(
      static_cast<void>(detail::make_conditional_lease_patch(
          "lease-uid", "1050", "pod-a", "pod-b", "2026-01-01T00:00:01.000000Z",
          nlohmann::json{{"leaseTransitions", -1}})),
      std::invalid_argument);
}

TEST(KubernetesLeaseTimestampTest, UsesSixFractionalDigitsAcceptedByTheApiServer) {
  const auto value = std::chrono::system_clock::time_point(std::chrono::seconds(123) +
                                                            std::chrono::microseconds(456789));

  EXPECT_EQ(detail::format_kubernetes_lease_timestamp(value),
            "1970-01-01T00:02:03.456789Z");
}

TEST(KubernetesLeaseTimestampTest, ParsesCanonicalUtcWithUpToMicrosecondPrecision) {
  const auto midnight = std::chrono::system_clock::time_point(std::chrono::seconds(1767225600));
  struct Case {
    std::string_view timestamp;
    int expected_microseconds;
  };
  constexpr auto cases = std::to_array<Case>({
      {.timestamp = "2026-01-01T00:00:00Z", .expected_microseconds = 0},
      {.timestamp = "2026-01-01T00:00:00.1Z", .expected_microseconds = 100000},
      {.timestamp = "2026-01-01T00:00:00.123Z",
       .expected_microseconds = 123000},
      {.timestamp = "2026-01-01T00:00:00.123456Z",
       .expected_microseconds = 123456},
      {.timestamp = "2026-01-01T00:00:00.123456000Z",
       .expected_microseconds = 123456},
      {.timestamp = "2026-01-01T00:00:00.123456789Z",
       .expected_microseconds = 123457},
      {.timestamp = "2026-01-01T00:00:00.123456789012Z",
       .expected_microseconds = 123457},
      {.timestamp = "2026-01-01T00:00:00.999999999Z",
       .expected_microseconds = 1000000},
  });
  for (const auto &test_case : cases) {
    SCOPED_TRACE(test_case.timestamp);
    const auto parsed = detail::parse_kubernetes_lease_timestamp(test_case.timestamp);
    ASSERT_TRUE(parsed.has_value());
    EXPECT_EQ(test_support::checked_optional(parsed), midnight + std::chrono::microseconds(test_case.expected_microseconds));
  }
  EXPECT_TRUE(detail::parse_kubernetes_lease_timestamp("2024-02-29T23:59:59Z").has_value());
}

TEST(KubernetesLeaseTimestampTest, RejectsMalformedOrOutOfRangeUtcTimestamps) {
  constexpr auto malformed = std::to_array<std::string_view>({
      "2026-01-01T00:00:00XZ",
      "2026-01-01T00:00:00.12XZ",
      "2026-01-01T00:00:00.123garbageZ",
      "2026-01-01T00:00:00.Z",
      "2026-01-01T00:00:00Zgarbage",
      "2026-01-01T00:00:00+00:00",
      "2026-02-29T00:00:00Z",
      "2026-04-31T00:00:00Z",
      "2026-13-01T00:00:00Z",
      "2026-01-01T24:00:00Z",
      "2026-01-01T00:60:00Z",
      "2026-01-01T00:00:60Z",
      "2026-1-01T00:00:00Z",
      "2026-01-01 00:00:00Z",
      "9999-01-01T00:00:00Z",
  });
  for (const auto value : malformed) {
    SCOPED_TRACE(value);
    EXPECT_FALSE(detail::parse_kubernetes_lease_timestamp(value).has_value());
  }
}

TEST(KubernetesLeaseTimestampTest,
     NeverExpiresForeignHolderUsingLocalWallClock) {
  const auto now = std::chrono::system_clock::time_point(std::chrono::seconds(1767225600));
  nlohmann::json spec = {{"holderIdentity", "another-pod"}, {"leaseDurationSeconds", kFixtureLeaseDurationSeconds}};
  EXPECT_FALSE(detail::inspect_kubernetes_lease_spec(spec, now).has_value());
  spec["renewTime"] = "2025-12-31T23:59:46Z";
  auto observation = detail::inspect_kubernetes_lease_spec(spec, now);
  ASSERT_TRUE(observation.has_value());
  EXPECT_FALSE(test_support::checked_optional(observation).expired);
  spec["renewTime"] = "2025-12-31T23:59:45Z";
  observation = detail::inspect_kubernetes_lease_spec(spec, now);
  ASSERT_TRUE(observation.has_value());
  EXPECT_FALSE(test_support::checked_optional(observation).expired);
  observation = detail::inspect_kubernetes_lease_spec(
      spec, now + std::chrono::hours(kForwardWallClockJumpHours));
  ASSERT_TRUE(observation.has_value());
  EXPECT_FALSE(test_support::checked_optional(observation).expired);
}

TEST(KubernetesLeaseTimestampTest,
     ConfirmedForeignHolderFencesBeforeLeasePatch) {
  const auto now =
      std::chrono::system_clock::time_point(std::chrono::seconds(1767225600));
  const nlohmann::json spec = {{"holderIdentity", "replacement-pod"},
                               {"leaseDurationSeconds", 15},
                               {"renewTime", "2026-01-01T00:00:00Z"}};
  const auto observation = detail::inspect_kubernetes_lease_spec(spec, now);
  ASSERT_TRUE(observation.has_value());
  ASSERT_FALSE(test_support::checked_optional(observation).expired);

  const PartitionOwnershipIdentity identity{
      .partition_id = 0,
      .holder_identity = "original-pod",
      .trading_session_id = "regular-session"};
  const std::chrono::steady_clock::time_point started_at{};
  LeaseFencedPartitionOwnershipPermit permit(
      identity, std::chrono::seconds(kTestPermitDeadlineSeconds));
  ASSERT_TRUE(permit.confirm_renewal(identity, started_at));

  EXPECT_FALSE(detail::apply_lease_observation_for_patch(
      permit, identity, test_support::checked_optional(observation), started_at + std::chrono::seconds(1)));
  EXPECT_EQ(permit.status().state, PartitionOwnershipState::kSelfFenced);
  EXPECT_EQ(permit.status().reason, "LEASE_HOLDER_IDENTITY_MISMATCH");
  EXPECT_FALSE(permit.try_begin_external_admission().has_value());
  EXPECT_FALSE(
      permit.confirm_renewal(identity, started_at + std::chrono::seconds(2)));
}

TEST(KubernetesLeaseTimestampTest,
     ApparentlyExpiredForeignHolderFencesOldOwner) {
  const auto now =
      std::chrono::system_clock::time_point(std::chrono::seconds(1767225600));
  const nlohmann::json spec = {{"holderIdentity", "replacement-pod"},
                               {"leaseDurationSeconds", 15},
                               {"renewTime", "2025-12-31T23:59:44Z"}};
  const auto observation = detail::inspect_kubernetes_lease_spec(spec, now);
  ASSERT_TRUE(observation.has_value());
  ASSERT_FALSE(test_support::checked_optional(observation).expired);

  const PartitionOwnershipIdentity identity{
      .partition_id = 0,
      .holder_identity = "original-pod",
      .trading_session_id = "regular-session"};
  const std::chrono::steady_clock::time_point started_at{};
  LeaseFencedPartitionOwnershipPermit permit(
      identity, std::chrono::seconds(kTestPermitDeadlineSeconds));
  ASSERT_TRUE(permit.confirm_renewal(identity, started_at));

  EXPECT_FALSE(detail::apply_lease_observation_for_patch(
      permit, identity, test_support::checked_optional(observation), started_at + std::chrono::seconds(1)));
  EXPECT_EQ(permit.status().state, PartitionOwnershipState::kSelfFenced);
}

TEST(KubernetesLeaseTimestampTest, RejectsMalformedPresentRenewTimeForUnheldLease) {
  const auto now = std::chrono::system_clock::time_point(std::chrono::seconds(1767225600));
  nlohmann::json spec = {{"holderIdentity", ""}, {"leaseDurationSeconds", kFixtureLeaseDurationSeconds}};
  for (const nlohmann::json &malformed : {
           nlohmann::json("2026-01-01T00:00:00XZ"),
           nlohmann::json("2026-02-29T00:00:00Z"),
           nlohmann::json(""), nlohmann::json(nullptr), nlohmann::json(123)}) {
    spec["renewTime"] = malformed;
    SCOPED_TRACE(spec.dump());
    EXPECT_FALSE(detail::inspect_kubernetes_lease_spec(spec, now).has_value());
  }
}

TEST(KubernetesLeaseTimestampTest, AcquiresUnheldLeaseWhenRenewTimeIsAbsent) {
  const auto now = std::chrono::system_clock::time_point(std::chrono::seconds(1767225600));
  const nlohmann::json spec = {{"holderIdentity", ""},
                               {"leaseDurationSeconds", 15}};
  const auto observation = detail::inspect_kubernetes_lease_spec(spec, now);
  ASSERT_TRUE(observation.has_value());
  EXPECT_TRUE(test_support::checked_optional(observation).expired);
  EXPECT_TRUE(test_support::checked_optional(observation).holder_identity.empty());
  EXPECT_EQ(test_support::checked_optional(observation).duration_seconds, 15);
}

TEST(KubernetesLeaseTimestampTest, RejectsExplicitInvalidLeaseDurationWithoutThrowing) {
  const auto now = std::chrono::system_clock::time_point(std::chrono::seconds(1767225600));
  nlohmann::json spec = {{"holderIdentity", ""}};
  for (const nlohmann::json &malformed : {
           nlohmann::json(0), nlohmann::json(-1), nlohmann::json(15.0),
           nlohmann::json("15"), nlohmann::json(true), nlohmann::json(nullptr),
           nlohmann::json(static_cast<std::int64_t>(std::numeric_limits<int>::max()) + 1),
           nlohmann::json(std::numeric_limits<std::uint64_t>::max())}) {
    spec["leaseDurationSeconds"] = malformed;
    SCOPED_TRACE(spec.dump());
    EXPECT_FALSE(detail::inspect_kubernetes_lease_spec(spec, now).has_value());
  }
  spec["leaseDurationSeconds"] = kFixtureLeaseDurationSeconds;
  const auto valid = detail::inspect_kubernetes_lease_spec(spec, now);
  ASSERT_TRUE(valid.has_value());
  EXPECT_EQ(test_support::checked_optional(valid).duration_seconds, 15);
  EXPECT_TRUE(test_support::checked_optional(valid).expired);
  spec["leaseDurationSeconds"] = 1;
  EXPECT_FALSE(detail::inspect_kubernetes_lease_spec(spec, now).has_value());
}

TEST(KubernetesLeaseTimestampTest, RejectsMalformedExplicitHolderIdentity) {
  const auto now = std::chrono::system_clock::time_point(std::chrono::seconds(1767225600));
  const nlohmann::json spec = {{"holderIdentity", 19}, {"leaseDurationSeconds", 15}};
  EXPECT_FALSE(detail::inspect_kubernetes_lease_spec(spec, now).has_value());
}

TEST(RdkafkaRuntimeAdapterTest, GivesRecoveryMetadataQueriesAtLeastOneSecond) {
  EXPECT_EQ(detail::kafka_offset_query_timeout(std::chrono::milliseconds(100)),
            std::chrono::seconds(1));
  EXPECT_EQ(detail::kafka_offset_query_timeout(std::chrono::milliseconds(1500)),
            std::chrono::milliseconds(1500));
}

TEST(RdkafkaRuntimeAdapterTest, RejectsLocalOutOfRangeConsumerPartitionBeforeAssign) {
  RdkafkaDirectPartitionKafkaConsumer consumer(
      "127.0.0.1:1", "local-partition-check",
      std::chrono::milliseconds(kConsumerPollTimeoutMs));
  EXPECT_THROW(consumer.assign({.topic = "matching.commands",
                                .partition = kFirstOutOfRangeLocalPartition,
                                .profile = MatchingTopologyProfile::kLocalFiveFourHundred}),
               std::invalid_argument);
}

TEST(RdkafkaRuntimeAdapterTest, RejectsLocalOutOfRangeEventPartitionBeforePublish) {
  RdkafkaMatchingEventPublisher publisher(
      "127.0.0.1:1", "matching.events",
      std::chrono::milliseconds(kConsumerPollTimeoutMs),
      MatchingTopologyProfile::kLocalFiveFourHundred);
  const MatchingEventRecord event{.key = "event",
                                  .partition_id = kFirstOutOfRangeLocalPartition,
                                  .source_input_offset = kTestSourceInputOffset,
                                  .output_index = 0,
                                  .value = "payload"};
  EXPECT_THROW((void)publisher.submit_async(event, 1), std::invalid_argument);
}

TEST(RdkafkaRuntimeAdapterTest,
     RejectsConsumerTimeoutBeyondLibrdkafkaIntRange) {
  const auto timeout =
      std::chrono::milliseconds(std::numeric_limits<int>::max()) +
      std::chrono::milliseconds(1);

  EXPECT_THROW(RdkafkaDirectPartitionKafkaConsumer(
                   "127.0.0.1:1", "timeout-boundary-test", timeout),
               std::invalid_argument);
}

TEST(RdkafkaRuntimeAdapterTest,
     RejectsPublisherFlushTimeoutBeyondLibrdkafkaIntRange) {
  const auto timeout =
      std::chrono::milliseconds(std::numeric_limits<int>::max()) +
      std::chrono::milliseconds(1);

  EXPECT_THROW(
      RdkafkaMatchingEventPublisher("127.0.0.1:1", "matching.events", timeout),
      std::invalid_argument);
}

TEST(RdkafkaRuntimeAdapterTest, RetriesOnlyCoordinatorTransitionsAndUnstableOffsets) {
  EXPECT_TRUE(
      detail::kafka_offset_query_should_retry(RdKafka::ERR_NOT_COORDINATOR));
  EXPECT_TRUE(detail::kafka_offset_query_should_retry(
      RdKafka::ERR_UNSTABLE_OFFSET_COMMIT));
  EXPECT_FALSE(
      detail::kafka_offset_query_should_retry(RdKafka::ERR__TIMED_OUT));
  EXPECT_FALSE(
      detail::kafka_offset_query_should_retry(RdKafka::ERR__TRANSPORT));
}

TEST(RdkafkaRuntimeAdapterTest, UsesBoundedExponentialCoordinatorBackoff) {
  EXPECT_EQ(detail::kafka_offset_query_max_attempts(), 5U);
  EXPECT_EQ(detail::kafka_offset_query_backoff(0), std::chrono::milliseconds(100));
  EXPECT_EQ(detail::kafka_offset_query_backoff(1), std::chrono::milliseconds(200));
  EXPECT_EQ(detail::kafka_offset_query_backoff(2), std::chrono::milliseconds(400));
  EXPECT_EQ(detail::kafka_offset_query_backoff(3), std::chrono::milliseconds(800));
  EXPECT_EQ(detail::kafka_offset_query_backoff(99), std::chrono::milliseconds(800));
}

TEST(RdkafkaRuntimeAdapterTest, RetriesACoordinatorTransitionBeforeReturningTheOffset) {
  std::size_t attempts = 0;
  const auto result = detail::kafka_offset_query_with_retry([&] {
    ++attempts;
    if (attempts < kTransientFailureAttempts) {
      return detail::KafkaOffsetQueryAttempt{
          .error = RdKafka::ERR_NOT_COORDINATOR,
          .committed_offset = std::nullopt,
          .error_from_query = true};
    }
    return detail::KafkaOffsetQueryAttempt{
        .error = RdKafka::ERR_NO_ERROR,
        .committed_offset = kResolvedCommittedOffset,
        .error_from_query = false};
  });

  EXPECT_EQ(attempts, 3U);
  EXPECT_EQ(result.error, RdKafka::ERR_NO_ERROR);
  ASSERT_TRUE(result.committed_offset.has_value());
  EXPECT_EQ(test_support::checked_optional(result.committed_offset), 42);
}

TEST(RdkafkaRuntimeAdapterTest,
     RetriesAnUnstableTransactionalOffsetUntilItIsResolved) {
  std::size_t attempts = 0;
  const auto result = detail::kafka_offset_query_with_retry([&] {
    ++attempts;
    if (attempts == 1) {
      return detail::KafkaOffsetQueryAttempt{
          .error = RdKafka::ERR_UNSTABLE_OFFSET_COMMIT,
          .committed_offset = std::nullopt,
          .error_from_query = false};
    }
    return detail::KafkaOffsetQueryAttempt{.error = RdKafka::ERR_NO_ERROR,
                                           .committed_offset = kFixtureCommittedOffset,
                                           .error_from_query = false};
  });

  EXPECT_EQ(attempts, 2U);
  EXPECT_EQ(result.error, RdKafka::ERR_NO_ERROR);
  ASSERT_TRUE(result.committed_offset.has_value());
  EXPECT_EQ(test_support::checked_optional(result.committed_offset), 2);
}

TEST(RdkafkaRuntimeAdapterTest, StopsImmediatelyOnANonRetryableOffsetError) {
  std::size_t attempts = 0;
  const auto result = detail::kafka_offset_query_with_retry([&] {
    ++attempts;
    return detail::KafkaOffsetQueryAttempt{.error = RdKafka::ERR__TIMED_OUT,
                                           .committed_offset = std::nullopt,
                                           .error_from_query = true};
  });

  EXPECT_EQ(attempts, 1U);
  EXPECT_EQ(result.error, RdKafka::ERR__TIMED_OUT);
}

TEST(RdkafkaRuntimeAdapterTest, FailsClosedAfterTheCoordinatorRetryBudgetIsExhausted) {
  std::size_t attempts = 0;
  const auto result = detail::kafka_offset_query_with_retry([&] {
    ++attempts;
    return detail::KafkaOffsetQueryAttempt{
        .error = RdKafka::ERR_NOT_COORDINATOR,
        .committed_offset = std::nullopt,
        .error_from_query = true};
  });

  EXPECT_EQ(attempts, detail::kafka_offset_query_max_attempts());
  EXPECT_EQ(result.error, RdKafka::ERR_NOT_COORDINATOR);
  EXPECT_TRUE(result.error_from_query);
}

TEST(RdkafkaRuntimeAdapterTest,
     FailsClosedAfterAnUnstableOffsetRetryBudgetIsExhausted) {
  std::size_t attempts = 0;
  const auto result = detail::kafka_offset_query_with_retry([&] {
    ++attempts;
    return detail::KafkaOffsetQueryAttempt{
        .error = RdKafka::ERR_UNSTABLE_OFFSET_COMMIT,
        .committed_offset = std::nullopt,
        .error_from_query = false};
  });

  EXPECT_EQ(attempts, detail::kafka_offset_query_max_attempts());
  EXPECT_EQ(result.error, RdKafka::ERR_UNSTABLE_OFFSET_COMMIT);
  EXPECT_FALSE(result.committed_offset.has_value());
}

TEST(RdkafkaCppApiBrokerTest,
     PreservesBinaryRecordAndCommittedOffsetAcrossAdapters) {
  // Run against an explicitly disposable, one-partition Kafka topic. No
  // regular unit-test invocation may contact a shared broker.
  const char* bootstrap =
      std::getenv("SIMPLEMATCH_KAFKA_CPP_API_SMOKE_BROKERS");
  const char* topic = std::getenv("SIMPLEMATCH_KAFKA_CPP_API_SMOKE_TOPIC");
  if (bootstrap == nullptr || topic == nullptr || *bootstrap == '\0' ||
      *topic == '\0') {
    GTEST_SKIP() << "No isolated Kafka C++ API broker fixture is configured";
  }

  constexpr auto kTimeout = std::chrono::milliseconds(5000);
  const std::string expected_key("binary-key\0part", 15);
  const std::string expected_value("binary-value\0payload", 20);
  const MatchingEventRecord event{.key = expected_key,
                                  .partition_id = 0,
                                  .source_input_offset = 0,
                                  .output_index = 0,
                                  .value = expected_value};
  RdkafkaMatchingEventPublisher publisher(bootstrap, topic, kTimeout);
  ASSERT_TRUE(publisher.publish(event));

  const std::string group =
      "simplematch-cpp-api-smoke-" +
      std::to_string(
          std::chrono::steady_clock::now().time_since_epoch().count());
  RdkafkaDirectPartitionKafkaConsumer consumer(
      bootstrap, group, std::chrono::milliseconds(kConsumerPollTimeoutMs));
  const DirectKafkaPartitionAssignment assignment{.topic = topic,
                                                  .partition = 0};
  consumer.assign(assignment);
  const auto offsets = consumer.offsets();
  ASSERT_GE(offsets.end_offset, 1);
  ASSERT_FALSE(offsets.committed_offset.has_value());

  const std::int64_t published_offset = offsets.end_offset - 1;
  consumer.seek(published_offset);
  std::optional<AssignedCommandRecord> polled;
  for (int attempt = 0; attempt < kMaximumPollAttempts && !polled.has_value();
       ++attempt) {
    polled = consumer.poll();
  }
  ASSERT_TRUE(polled.has_value());
  EXPECT_EQ(test_support::checked_optional(polled).assignment, assignment);
  EXPECT_EQ(test_support::checked_optional(polled).offset, published_offset);
  EXPECT_EQ(test_support::checked_optional(polled).key, expected_key);
  EXPECT_EQ(test_support::checked_optional(polled).value, expected_value);

  consumer.commit_synchronously(offsets.end_offset);
  const auto committed = consumer.offsets();
  ASSERT_TRUE(committed.committed_offset.has_value());
  EXPECT_EQ(test_support::checked_optional(committed.committed_offset), offsets.end_offset);
  const auto replay =
      consumer.read_retained_batch(published_offset, offsets.end_offset, 1);
  ASSERT_EQ(replay.size(), 1U);
  EXPECT_EQ(replay.front().key, expected_key);
  EXPECT_EQ(replay.front().value, expected_value);
}

TEST(RdkafkaCppApiBrokerTest,
     RejectsPendingTransactionalOffsetAndRecoversFromCommittedNext) {
  const char* bootstrap =
      std::getenv("SIMPLEMATCH_KAFKA_CPP_API_SMOKE_BROKERS");
  const char* topic = std::getenv("SIMPLEMATCH_KAFKA_CPP_API_SMOKE_TOPIC");
  if (bootstrap == nullptr || topic == nullptr || *bootstrap == '\0' ||
      *topic == '\0') {
    const char* required =
        std::getenv("SIMPLEMATCH_KAFKA_CPP_API_REQUIRE_FIXTURE");
    if (required != nullptr && std::string_view(required) == "1") {
      FAIL() << "Isolated Native transactional Broker fixture is required";
    }
    GTEST_SKIP()
        << "No isolated Native transactional offset fixture is configured";
  }

  constexpr int kTransactionTimeoutMs = 15000;
  constexpr auto kPollTimeout = std::chrono::milliseconds(100);
  constexpr auto kPublishTimeout = std::chrono::seconds(5);
  const std::string topic_name(topic);
  const std::string identity = std::to_string(
      std::chrono::steady_clock::now().time_since_epoch().count());
  const std::string group = "simplematch-native-stable-offset-" + identity;
  const DirectKafkaPartitionAssignment assignment{.topic = topic_name,
                                                  .partition = 0};

  RdkafkaDirectPartitionKafkaConsumer consumer(bootstrap, group, kPollTimeout);
  consumer.assign(assignment);
  const auto initial = consumer.offsets();
  ASSERT_FALSE(initial.committed_offset.has_value());

  // The broker/topic are explicitly disposable; every test run owns its
  // consumer group and transaction. Offset preconditions are never inherited.
  RdkafkaMatchingEventPublisher publisher(bootstrap, topic_name,
                                          kPublishTimeout);
  for (std::int64_t index = 0; index != kFixtureRecordCount; ++index) {
    ASSERT_TRUE(publisher.publish(
        {.key = "transactional-input-" + identity + "-" + std::to_string(index),
         .partition_id = 0,
         .source_input_offset = initial.end_offset + index,
         .output_index = 0,
         .value = "committed-input-" + std::to_string(index)}));
  }
  const auto appended = consumer.offsets();
  ASSERT_EQ(appended.end_offset, initial.end_offset + 2);
  const auto first_next = initial.end_offset + 1;
  const auto second_next = initial.end_offset + 2;

  auto metadata_config = std::unique_ptr<RdKafka::Conf>(
      RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));
  ASSERT_NE(metadata_config, nullptr);
  std::string error;
  ASSERT_EQ(metadata_config->set("bootstrap.servers", bootstrap, error),
            RdKafka::Conf::CONF_OK)
      << error;
  ASSERT_EQ(metadata_config->set("group.id", group, error),
            RdKafka::Conf::CONF_OK)
      << error;
  ASSERT_EQ(metadata_config->set("enable.auto.commit", "false", error),
            RdKafka::Conf::CONF_OK)
      << error;
  ASSERT_EQ(metadata_config->set("enable.auto.offset.store", "false", error),
            RdKafka::Conf::CONF_OK)
      << error;
  auto metadata_consumer = std::unique_ptr<RdKafka::KafkaConsumer>(
      RdKafka::KafkaConsumer::create(metadata_config.get(), error));
  ASSERT_NE(metadata_consumer, nullptr) << error;
  auto metadata = std::unique_ptr<RdKafka::ConsumerGroupMetadata>(
      metadata_consumer->groupMetadata());
  ASSERT_NE(metadata, nullptr);

  auto producer_config = std::unique_ptr<RdKafka::Conf>(
      RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));
  ASSERT_NE(producer_config, nullptr);
  ASSERT_EQ(producer_config->set("bootstrap.servers", bootstrap, error),
            RdKafka::Conf::CONF_OK)
      << error;
  ASSERT_EQ(
      producer_config->set("transactional.id",
                           "simplematch-native-stable-" + identity, error),
      RdKafka::Conf::CONF_OK)
      << error;
  ASSERT_EQ(producer_config->set("allow.auto.create.topics", "false", error),
            RdKafka::Conf::CONF_OK)
      << error;
  bool transaction_open = false;
  // An ASSERT_* may return from this test while the offset transaction is
  // pending. Abort before deleting its producer, without masking that failure.
  const auto dispose_producer = [&](RdKafka::Producer* handle) noexcept {
    if (handle == nullptr) {
      return;
    }
    if (transaction_open) {
      try {
        std::unique_ptr<RdKafka::Error> abort_error(
            handle->abort_transaction(kTransactionTimeoutMs));
      } catch (...) {
        // Test cleanup is best effort; retain the original assertion result.
      }
    }
    delete handle;
  };
  auto producer =
      std::unique_ptr<RdKafka::Producer, decltype(dispose_producer)>(
          RdKafka::Producer::create(producer_config.get(), error),
          dispose_producer);
  ASSERT_NE(producer, nullptr) << error;
  auto transaction_error = std::unique_ptr<RdKafka::Error>(
      producer->init_transactions(kTransactionTimeoutMs));
  ASSERT_EQ(transaction_error, nullptr)
      << (transaction_error ? transaction_error->str() : "");

  const auto stage_offset = [&](std::int64_t next_offset) {
    auto partition = std::unique_ptr<RdKafka::TopicPartition>(
        RdKafka::TopicPartition::create(topic_name, 0, next_offset));
    const std::vector<RdKafka::TopicPartition*> partitions{partition.get()};
    return std::unique_ptr<RdKafka::Error>(
        producer->send_offsets_to_transaction(partitions, metadata.get(),
                                              kTransactionTimeoutMs));
  };

  transaction_open = true;
  transaction_error.reset(producer->begin_transaction());
  ASSERT_EQ(transaction_error, nullptr)
      << (transaction_error ? transaction_error->str() : "");
  transaction_error = stage_offset(first_next);
  ASSERT_EQ(transaction_error, nullptr)
      << (transaction_error ? transaction_error->str() : "");
  transaction_error.reset(producer->commit_transaction(kTransactionTimeoutMs));
  ASSERT_EQ(transaction_error, nullptr)
      << (transaction_error ? transaction_error->str() : "");
  transaction_open = false;
  ASSERT_EQ(consumer.offsets().committed_offset, first_next);

  // An independent, already stable group checks coordinator responsiveness
  // while the subject group's transactional offset remains in flight.
  RdkafkaDirectPartitionKafkaConsumer control(
      bootstrap, "simplematch-native-stable-control-" + identity, kPollTimeout);
  control.assign(assignment);
  control.commit_synchronously(first_next);
  ASSERT_EQ(control.offsets().committed_offset, first_next);

  transaction_open = true;
  transaction_error.reset(producer->begin_transaction());
  ASSERT_EQ(transaction_error, nullptr)
      << (transaction_error ? transaction_error->str() : "");
  transaction_error = stage_offset(second_next);
  ASSERT_EQ(transaction_error, nullptr)
      << (transaction_error ? transaction_error->str() : "");
  ASSERT_EQ(control.offsets().committed_offset, first_next);
  // A pending transactional commit cannot authorize a recovery seek to K2.
  try {
    static_cast<void>(consumer.offsets());
    FAIL() << "Recovery admitted a pending transactional group offset";
  } catch (const std::runtime_error& failure) {
    const std::string_view message(failure.what());
    EXPECT_NE(message.find("unable to query Matching Kafka committed offset:"),
              std::string_view::npos);
    // A broker can hold OffsetFetch while a transaction is pending until the
    // client deadline, rather than returning ERR_UNSTABLE_OFFSET_COMMIT.
    EXPECT_TRUE(
        message.find(RdKafka::err2str(RdKafka::ERR_UNSTABLE_OFFSET_COMMIT)) !=
            std::string_view::npos ||
        message.find(RdKafka::err2str(RdKafka::ERR__TIMED_OUT)) !=
            std::string_view::npos)
        << failure.what();
  }
  ASSERT_EQ(control.offsets().committed_offset, first_next);

  transaction_error.reset(producer->commit_transaction(kTransactionTimeoutMs));
  ASSERT_EQ(transaction_error, nullptr)
      << (transaction_error ? transaction_error->str() : "");
  transaction_open = false;
  const auto recovered = consumer.offsets();
  ASSERT_EQ(recovered.committed_offset, second_next);
  ASSERT_EQ(recovered.end_offset, second_next);
  const auto retained =
      consumer.read_retained_batch(first_next, second_next, 1);
  ASSERT_EQ(retained.size(), 1U);
  EXPECT_EQ(retained.front().offset, first_next);
  EXPECT_EQ(retained.front().value, "committed-input-1");
  consumer.seek(second_next);
  EXPECT_FALSE(consumer.poll().has_value())
      << "Recovery must resume after the committed input prefix";
}

} // namespace
} // namespace simplematch::matching
