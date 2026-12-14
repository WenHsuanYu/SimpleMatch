#include <gtest/gtest.h>
#include <librdkafka/rdkafkacpp.h>

#include <array>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <initializer_list>
#include <iostream>
#include <limits>
#include <memory>
#include <nlohmann/json.hpp>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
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
constexpr int kFixtureLeaseDurationSeconds = 15;
constexpr int kTransientFailureAttempts = 3;
constexpr int kFixtureCommittedOffset = 2;
constexpr int kFixtureRecordCount = 2;

constexpr auto kForwardWallClockJumpHours = 24;
constexpr auto kTestPermitDeadlineSeconds = 5;
constexpr auto kResolvedCommittedOffset = 42;
constexpr auto kConsumerPollTimeoutMs = 100;
constexpr auto kMaximumPollAttempts = 100;
constexpr std::int32_t kFirstOutOfRangeLocalPartition = 5;
constexpr std::int64_t kTestSourceInputOffset = 10;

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
     ConditionalJsonPatchRejectsMismatchedHolderEvenAtSameLeaseVersion) {
  const nlohmann::json spec = {{"holderIdentity", "matching-4:pod-a:0"},
                               {"leaseDurationSeconds", 15},
                               {"leaseTransitions", 1}};
  const auto patch = detail::make_conditional_lease_patch(
      "lease-uid", "1050", "matching-4:pod-a:0", "matching-4:pod-a:1",
      "2026-12-07T00:00:01.000000Z", spec);
  const nlohmann::json lease = {
      {"metadata", {{"uid", "lease-uid"}, {"resourceVersion", "1050"}}},
      {"spec", spec}};
  EXPECT_EQ(lease.patch(patch).at("spec").at("holderIdentity"),
            "matching-4:pod-a:1");
  auto conflicting = lease;
  conflicting["spec"]["holderIdentity"] = "matching-4:foreign-pod:0";
  EXPECT_THROW(static_cast<void>(conflicting.patch(patch)),
               nlohmann::json::exception);
  EXPECT_THROW(static_cast<void>(detail::make_conditional_lease_patch(
                   "lease-uid", "1050", "matching-4:pod-a:0",
                   "matching-4:pod-a:1", "2026-12-07T00:00:01.000000Z",
                   conflicting.at("spec"))), std::invalid_argument);

  // A freshly created, unheld Lease may omit holderIdentity altogether.
  auto unheld = lease;
  unheld["spec"].erase("holderIdentity");
  const auto initial_claim = detail::make_conditional_lease_patch(
      "lease-uid", "1050", "", "matching-4:pod-a:1",
      "2026-12-07T00:00:01.000000Z", unheld.at("spec"));
  EXPECT_EQ(unheld.patch(initial_claim).at("spec").at("holderIdentity"),
            "matching-4:pod-a:1");
}

TEST(KubernetesLeaseTakeoverTest,
     SamePodSigkillRequiresKubeletAttestedPredecessorIncarnation) {
  const std::string previous = "matching-4:pod-uid:" + std::string(32, 'a');
  const std::string successor = "matching-4:pod-uid:" + std::string(32, 'b');
  nlohmann::json pod = {
      {"metadata", {{"name", "matching-4"}, {"namespace", "local"},
                    {"uid", "pod-uid"}}},
      {"spec", {{"nodeName", "worker-1"}}},
      {"status", {{"phase", "Running"}}}};
  pod["spec"]["containers"] = nlohmann::json::array({
      {{"name", "matching"},
       {"command", nlohmann::json::array({"/app/simplematch-matching"})},
       {"terminationMessagePath", "/dev/termination-log"},
       {"terminationMessagePolicy", "File"}}});
  pod["status"]["containerStatuses"] = nlohmann::json::array({
      {{"name", "matching"}, {"restartCount", 1},
       {"containerID", "containerd://" + std::string(64, 'b')},
       {"state", {{"running", {{"startedAt", "2026-12-07T01:02:00Z"}}}}},
       {"lastState", {{"terminated", {
         {"message", previous}, {"exitCode", 137}, {"reason", "Error"},
         {"containerID", "containerd://" + std::string(64, 'a')},
         {"startedAt", "2026-12-07T01:00:00Z"},
         {"finishedAt", "2026-12-07T01:01:00Z"}}}}}}});

  ASSERT_TRUE(detail::certifies_same_pod_sigkill(pod, "local", previous, successor));
  auto changed = pod;
  changed["status"]["containerStatuses"][0]["lastState"]["terminated"]["message"] =
      "matching-4:pod-uid:" + std::string(32, 'c');
  EXPECT_FALSE(detail::certifies_same_pod_sigkill(changed, "local", previous, successor));
  changed = pod;
  changed["status"]["containerStatuses"][0]["lastState"]["terminated"]["exitCode"] = 0;
  EXPECT_FALSE(detail::certifies_same_pod_sigkill(changed, "local", previous, successor));
  changed = pod;
  changed["status"]["containerStatuses"][0]["lastState"]["terminated"].erase("containerID");
  EXPECT_FALSE(detail::certifies_same_pod_sigkill(changed, "local", previous, successor));
  changed = pod;
  changed["status"]["containerStatuses"][0]["state"]["running"]["startedAt"] =
      "2026-12-07T01:00:00Z";
  EXPECT_FALSE(detail::certifies_same_pod_sigkill(changed, "local", previous, successor));
  changed = pod;
  changed["metadata"]["uid"] = "different-pod";
  EXPECT_FALSE(detail::certifies_same_pod_sigkill(changed, "local", previous, successor));
  changed = pod;
  changed["spec"]["shareProcessNamespace"] = true;
  EXPECT_FALSE(detail::certifies_same_pod_sigkill(changed, "local", previous, successor));
  changed = pod;
  changed["status"]["containerStatuses"][0]["lastState"]["terminated"]["reason"] =
      "ContainerStatusUnknown";
  EXPECT_FALSE(detail::certifies_same_pod_sigkill(changed, "local", previous, successor));
  changed = pod;
  changed["status"]["containerStatuses"][0]["lastState"]["terminated"]["message"] = "";
  EXPECT_FALSE(detail::certifies_same_pod_sigkill(changed, "local", previous, successor));
  EXPECT_FALSE(detail::certifies_same_pod_sigkill(pod, "local", previous, previous));
  EXPECT_FALSE(detail::certifies_same_pod_sigkill(pod, "foreign", previous, successor));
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
  const nlohmann::json initial = {
      {"metadata", {{"uid", "lease-uid"}, {"resourceVersion", "1050"}}},
      {"spec", existing}};
  const auto renewed = initial.patch(patch);
  EXPECT_EQ(renewed.at("spec").at("holderIdentity"), "pod-a");
  EXPECT_EQ(renewed.at("spec").at("leaseDurationSeconds"), 15);
  EXPECT_EQ(renewed.at("spec").at("renewTime"),
            "2026-01-01T00:00:01.000000Z");
  EXPECT_EQ(renewed.at("spec").at("leaseTransitions"), 3);
  EXPECT_THROW(
      static_cast<void>(detail::make_conditional_lease_patch(
          "lease-uid", "1050", "pod-a", "pod-b", "2026-01-01T00:00:01.000000Z",
          nlohmann::json{{"leaseTransitions", -1}})),
      std::invalid_argument);
}

TEST(KubernetesLeaseTakeoverTest,
     ConditionalReleaseRequiresCurrentHolderAndRejectsStaleOwner) {
  const nlohmann::json lease = {
      {"metadata", {{"uid", "lease-uid"}, {"resourceVersion", "1050"}}},
      {"spec",
       {{"holderIdentity", "matching-4:old-pod"},
        {"leaseDurationSeconds", 15},
        {"renewTime", "2026-12-06T00:00:00.000000Z"}}}};
  const auto release = detail::make_conditional_lease_release_patch(
      "lease-uid", "1050", "matching-4:old-pod");
  auto unheld = lease.patch(release);
  EXPECT_EQ(unheld.at("spec").at("holderIdentity"), "");
  unheld["metadata"]["resourceVersion"] = "1051";
  const auto successor = detail::make_conditional_lease_patch(
      "lease-uid", "1051", "", "matching-4:new-pod",
      "2026-12-06T00:00:01.000000Z", unheld.at("spec"));
  auto acquired = unheld.patch(successor);
  EXPECT_EQ(acquired.at("spec").at("holderIdentity"), "matching-4:new-pod");
  EXPECT_THROW(static_cast<void>(acquired.patch(release)),
               nlohmann::json::exception);
  EXPECT_THROW(static_cast<void>(
                   detail::make_conditional_lease_release_patch("lease-uid", "", "old")),
               std::invalid_argument);
}

TEST(KubernetesLeaseTakeoverTest,
     UnreachableApiDuringReleasePermanentlyRevokesLocalPermission) {
  const PartitionOwnershipIdentity owner{
      .partition_id = 0,
      .holder_identity = "matching-0:pod-a",
      .trading_session_id = "2026-08-11-regular"};
  LeaseFencedPartitionOwnershipPermit permit(owner, std::chrono::seconds(5));
  ASSERT_TRUE(permit.confirm_renewal(owner, {}));
  KubernetesLeaseOwnershipAdapter adapter(
      permit, owner, "matching-partition-00", "test-namespace",
      "https://127.0.0.1:1", "test-token", "",
      std::chrono::milliseconds(100));

  EXPECT_FALSE(adapter.release_after_handover());
  EXPECT_FALSE(permit.allows_processing());
  EXPECT_FALSE(permit.confirm_renewal(owner, {}));
  EXPECT_EQ(permit.status().state, PartitionOwnershipState::kSelfFenced);
}

TEST(KubernetesLeaseTakeoverTest,
     UncertainLeaseReleasePermanentlyRevokesLocalPermission) {
  const PartitionOwnershipIdentity owner{
      .partition_id = 0,
      .holder_identity = "matching-0:pod-a",
      .trading_session_id = "2026-08-11-regular"};
  LeaseFencedPartitionOwnershipPermit permit(owner, std::chrono::seconds(5));
  ASSERT_TRUE(permit.confirm_renewal(owner, {}));
  permit.report_renewal_uncertainty({});
  ASSERT_EQ(permit.status().state, PartitionOwnershipState::kLeaseUncertain);
  KubernetesLeaseOwnershipAdapter adapter(
      permit, owner, "matching-partition-00", "test-namespace",
      "https://127.0.0.1:1", "test-token", "",
      std::chrono::milliseconds(100));

  EXPECT_FALSE(adapter.release_after_handover());
  EXPECT_FALSE(permit.allows_processing());
  EXPECT_FALSE(permit.confirm_renewal(owner, {}));
  EXPECT_EQ(permit.status().state, PartitionOwnershipState::kSelfFenced);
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

TEST(KubernetesLeaseTimestampTest, ConfirmedOwnerCannotReclaimUnexpectedlyUnheldLease) {
  const nlohmann::json spec = {
      {"holderIdentity", ""}, {"leaseDurationSeconds", kFixtureLeaseDurationSeconds}};
  const auto observation = detail::inspect_kubernetes_lease_spec(spec, {});
  ASSERT_TRUE(observation.has_value());
  const PartitionOwnershipIdentity identity{
      .partition_id = 0, .holder_identity = "previous-owner",
      .trading_session_id = "regular-session"};
  const std::chrono::steady_clock::time_point started_at{};
  LeaseFencedPartitionOwnershipPermit permit(identity, std::chrono::seconds(5));
  ASSERT_TRUE(permit.confirm_renewal(identity, started_at));

  EXPECT_FALSE(detail::apply_lease_observation_for_patch(
      permit, identity, *observation, started_at + std::chrono::seconds(1)));
  EXPECT_EQ(permit.status().state, PartitionOwnershipState::kSelfFenced);
  EXPECT_FALSE(permit.try_begin_external_admission().has_value());
  EXPECT_FALSE(permit.confirm_renewal(identity, started_at + std::chrono::seconds(2)));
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

TEST(RdkafkaRuntimeAdapterTest, AtomicRuntimeCancellationDeniesBrokerInitialization) {
  RdkafkaDirectPartitionKafkaConsumer source(
      "127.0.0.1:1", "atomic-runtime-cancel",
      std::chrono::milliseconds(kConsumerPollTimeoutMs));
  source.assign({.topic = "matching.commands", .partition = 0});
  auto permit = std::make_shared<StaticPartitionOwnershipPermit>(PartitionOwnershipIdentity{
      .partition_id = 0, .holder_identity = "unit-owner", .trading_session_id = "unit"});
  RdkafkaAtomicCommandPublisher publisher("127.0.0.1:1", "matching.events", source, permit);
  publisher.set_runtime_permitted([] { return false; });
  EXPECT_FALSE(publisher.initialize(std::chrono::steady_clock::now() +
                                    std::chrono::seconds(2)));
  EXPECT_EQ(publisher.failure_reason(), "MATCHING_TRANSACTION_RUNTIME_STOPPED");
  EXPECT_FALSE(publisher.finish_for_handover());
  EXPECT_THROW(publisher.set_runtime_permitted([] { return true; }), std::logic_error);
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
  ASSERT_TRUE(publisher.finish_for_handover());
  EXPECT_FALSE(publisher.publish(event));
  EXPECT_EQ(publisher.submit_async(event, 1),
            MatchingPublicationSubmitResult::kFailedClosed);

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
  EXPECT_TRUE(consumer.finish_for_handover());
  EXPECT_THROW(consumer.commit_synchronously(offsets.end_offset),
               std::logic_error);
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

constexpr int kBrokerTransactionDeadlineMs = 15000;
constexpr int kBrokerEventPollMs = 100;
constexpr auto kBrokerOffsetPollTimeout = std::chrono::seconds(5);
using BrokerRecord = std::pair<std::string, std::string>;
using BrokerRecords = std::vector<BrokerRecord>;

std::unique_ptr<RdKafka::Conf> broker_configuration(
    const std::string& bootstrap,
    std::initializer_list<BrokerRecord> properties) {
  auto config = std::unique_ptr<RdKafka::Conf>(
      RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));
  if (!config) {
    throw std::runtime_error("Cannot allocate Kafka test configuration");
  }
  std::string error;
  if (config->set("bootstrap.servers", bootstrap, error) !=
      RdKafka::Conf::CONF_OK) {
    throw std::runtime_error(error);
  }
  for (const auto& [name, value] : properties) {
    if (config->set(name, value, error) != RdKafka::Conf::CONF_OK) {
      throw std::runtime_error(error);
    }
  }
  return config;
}

void require_broker_success(RdKafka::ErrorCode error) {
  if (error != RdKafka::ERR_NO_ERROR) {
    throw std::runtime_error(RdKafka::err2str(error));
  }
}

void require_transaction_success(RdKafka::Error* result) {
  const std::unique_ptr<RdKafka::Error> error(result);
  if (error) {
    throw std::runtime_error(error->str());
  }
}

std::unique_ptr<RdKafka::Producer> initialized_transaction_producer(
    const std::string& bootstrap, const std::string& identity) {
  auto config = broker_configuration(
      bootstrap, {{"transactional.id", identity},
                  {"allow.auto.create.topics", "false"}});
  std::string error;
  auto producer = std::unique_ptr<RdKafka::Producer>(
      RdKafka::Producer::create(config.get(), error));
  if (!producer) {
    throw std::runtime_error(error);
  }
  require_transaction_success(
      producer->init_transactions(kBrokerTransactionDeadlineMs));
  return producer;
}

std::unique_ptr<RdKafka::KafkaConsumer> assigned_broker_consumer(
    const std::string& bootstrap, const std::string& group,
    const DirectKafkaPartitionAssignment& assignment, std::int64_t offset,
    std::string_view isolation = "read_committed") {
  auto config = broker_configuration(
      bootstrap, {{"group.id", group}, {"enable.auto.commit", "false"},
                  {"enable.auto.offset.store", "false"},
                  {"isolation.level", std::string(isolation)},
                  {"enable.partition.eof", "true"},
                  {"allow.auto.create.topics", "false"}});
  std::string error;
  auto consumer = std::unique_ptr<RdKafka::KafkaConsumer>(
      RdKafka::KafkaConsumer::create(config.get(), error));
  if (!consumer) {
    throw std::runtime_error(error);
  }
  auto partition = std::unique_ptr<RdKafka::TopicPartition>(
      RdKafka::TopicPartition::create(assignment.topic, assignment.partition,
                                     offset));
  if (!partition) {
    throw std::runtime_error("Cannot allocate Kafka test partition");
  }
  const std::vector<RdKafka::TopicPartition*> partitions{partition.get()};
  require_broker_success(consumer->assign(partitions));
  return consumer;
}

void stage_broker_transaction(RdKafka::Producer& producer,
                              RdKafka::KafkaConsumer& consumer,
                              const DirectKafkaPartitionAssignment& source,
                              std::int64_t next_offset,
                              const std::string& events,
                              const BrokerRecords& records) {
  require_transaction_success(producer.begin_transaction());
  for (const auto& [key, value] : records) {
    // RK_MSG_COPY copies the immutable payload; the C++ API takes void*.
    require_broker_success(producer.produce(
        events, source.partition, RdKafka::Producer::RK_MSG_COPY,
        const_cast<char*>(value.data()), value.size(), key.data(), key.size(),
        0, nullptr));
  }
  require_broker_success(producer.flush(kBrokerTransactionDeadlineMs));
  const auto metadata = std::unique_ptr<RdKafka::ConsumerGroupMetadata>(
      consumer.groupMetadata());
  if (!metadata) {
    throw std::runtime_error("Missing direct-assignment group metadata");
  }
  auto offset = std::unique_ptr<RdKafka::TopicPartition>(
      RdKafka::TopicPartition::create(source.topic, source.partition,
                                     next_offset));
  if (!offset) {
    throw std::runtime_error("Cannot allocate Kafka test source offset");
  }
  const std::vector<RdKafka::TopicPartition*> offsets{offset.get()};
  require_transaction_success(producer.send_offsets_to_transaction(
      offsets, metadata.get(), kBrokerTransactionDeadlineMs));
}

struct BrokerObservation {
  BrokerRecords records;
  std::vector<std::int64_t> offsets;
};

BrokerObservation read_broker_events(RdKafka::KafkaConsumer& consumer,
                                     std::size_t maximum_polls = kMaximumPollAttempts) {
  BrokerObservation observation;
  for (std::size_t attempt = 0; attempt < maximum_polls; ++attempt) {
    const std::unique_ptr<RdKafka::Message> message(
        consumer.consume(kBrokerEventPollMs));
    if (!message) {
      throw std::runtime_error("Kafka event observer returned no message");
    }
    if (message->err() == RdKafka::ERR__PARTITION_EOF) {
      require_broker_success(consumer.close());
      return observation;
    }
    if (message->err() == RdKafka::ERR__TIMED_OUT) {
      continue;
    }
    require_broker_success(message->err());
    if (!message->key() || !message->payload()) {
      throw std::runtime_error("Missing event key or payload");
    }
    observation.records.emplace_back(
        *message->key(), std::string(static_cast<const char*>(message->payload()),
                                     message->len()));
    observation.offsets.push_back(message->offset());
  }
  throw std::runtime_error("Kafka event observer did not reach partition EOF");
}

TEST(RdkafkaCppApiBrokerTest,
     CommitsCompleteOutputsAndFencesUnresolvedPredecessor) {
  const char* bootstrap = std::getenv("SIMPLEMATCH_KAFKA_CPP_API_SMOKE_BROKERS");
  const char* commands = std::getenv("SIMPLEMATCH_KAFKA_CPP_API_SMOKE_TOPIC");
  const char* events = std::getenv("SIMPLEMATCH_KAFKA_CPP_API_SMOKE_EVENTS_TOPIC");
  if (!bootstrap || !commands || !events || !*bootstrap || !*commands || !*events) {
    const char* required = std::getenv("SIMPLEMATCH_KAFKA_CPP_API_REQUIRE_FIXTURE");
    if ((required && std::string_view(required) == "1") || bootstrap || commands || events) {
      FAIL() << "Two run-owned Kafka topics are required for this witness";
    }
    GTEST_SKIP() << "No isolated Native transactional Broker fixture configured";
  }
  ASSERT_NE(std::string_view(commands), std::string_view(events));
  std::cout << "Native Kafka client: " << RdKafka::version_str() << '\n';
  const std::string identity = std::to_string(
      std::chrono::steady_clock::now().time_since_epoch().count());
  const std::string group = "simplematch-native-publication-" + identity;
  const std::string transaction_id = "simplematch-native-partition-0-" + identity;
  const DirectKafkaPartitionAssignment source{.topic = commands, .partition = 0};
  const DirectKafkaPartitionAssignment output{.topic = events, .partition = 0};
  constexpr auto kPoll = kBrokerOffsetPollTimeout;
  constexpr std::int64_t kCommandCount = 4;
  RdkafkaDirectPartitionKafkaConsumer boundary(bootstrap, group, kPoll);
  boundary.assign(source);
  const auto start = boundary.offsets().end_offset;
  ASSERT_FALSE(boundary.offsets().committed_offset.has_value());
  RdkafkaMatchingEventPublisher seed(bootstrap, commands, std::chrono::seconds(5));
  for (std::int64_t index = 0; index < kCommandCount; ++index) {
    ASSERT_TRUE(seed.publish({.key = identity + std::to_string(index),
                              .partition_id = 0,
                              .source_input_offset = start + index,
                              .output_index = 0,
                              .value = "command"}));
  }
  ASSERT_EQ(boundary.offsets().end_offset, start + kCommandCount);
  auto source_consumer = assigned_broker_consumer(bootstrap, group, source, start);
  RdkafkaDirectPartitionKafkaConsumer output_boundary(bootstrap, group + "-output", kPoll);
  output_boundary.assign(output);
  const auto output_start = output_boundary.offsets().end_offset;
  const auto observe = [&](std::string_view isolation) {
    auto observer = assigned_broker_consumer(bootstrap, group + "-observer",
                                             output, output_start, isolation);
    return read_broker_events(*observer);
  };
  const std::string binary_key("event\0key", 9);
  const BrokerRecords single{{binary_key, std::string("one\0value", 9)}};
  const BrokerRecords aborted{{"aborted-0", "none"}, {"aborted-1", "none"}};
  const BrokerRecords predecessor{{"old-pending", "must-not-commit"}};
  const BrokerRecords multiple{{"final-0", "first"}, {"final-1", "second"}};
  auto old = initialized_transaction_producer(bootstrap, transaction_id);
  stage_broker_transaction(*old, *source_consumer, source, start + 1, events, {});
  require_transaction_success(old->commit_transaction(kBrokerTransactionDeadlineMs));
  ASSERT_EQ(boundary.offsets().committed_offset, start + 1);
  EXPECT_TRUE(observe("read_committed").records.empty());
  stage_broker_transaction(*old, *source_consumer, source, start + 2, events, single);
  require_transaction_success(old->commit_transaction(kBrokerTransactionDeadlineMs));
  ASSERT_EQ(boundary.offsets().committed_offset, start + 2);
  EXPECT_EQ(observe("read_committed").records, single);
  stage_broker_transaction(*old, *source_consumer, source, start + 3, events, aborted);
  require_transaction_success(old->abort_transaction(kBrokerTransactionDeadlineMs));
  ASSERT_EQ(boundary.offsets().committed_offset, start + 2);
  EXPECT_EQ(observe("read_committed").records, single);

  // The predecessor has delivered output and staged its offset, but has not
  // committed. The same transactional.id must resolve that transaction at init.
  stage_broker_transaction(*old, *source_consumer, source, start + 3, events, predecessor);
  auto successor = initialized_transaction_producer(bootstrap, transaction_id);
  ASSERT_EQ(boundary.offsets().committed_offset, start + 2);
  EXPECT_EQ(observe("read_committed").records, single);
  const std::unique_ptr<RdKafka::Error> fenced(
      old->commit_transaction(kBrokerTransactionDeadlineMs));
  ASSERT_NE(fenced, nullptr) << "Predecessor epoch remained able to commit";
  EXPECT_TRUE(fenced->is_fatal()) << fenced->str();
  stage_broker_transaction(*successor, *source_consumer, source, start + 3,
                           events, multiple);
  require_transaction_success(successor->commit_transaction(kBrokerTransactionDeadlineMs));
  ASSERT_EQ(boundary.offsets().committed_offset, start + 3);
  BrokerRecords expected = single;
  expected.insert(expected.end(), multiple.begin(), multiple.end());
  const auto committed = observe("read_committed");
  EXPECT_EQ(committed.records, expected);
  BrokerRecords physical = single;
  physical.insert(physical.end(), aborted.begin(), aborted.end());
  physical.insert(physical.end(), predecessor.begin(), predecessor.end());
  physical.insert(physical.end(), multiple.begin(), multiple.end());
  const auto uncommitted = observe("read_uncommitted");
  EXPECT_EQ(uncommitted.records, physical);
  ASSERT_EQ(committed.offsets.size(), expected.size());
  ASSERT_EQ(uncommitted.offsets.size(), physical.size());
  const std::vector<std::int64_t> expected_visible_offsets{
      uncommitted.offsets.front(), uncommitted.offsets.at(4),
      uncommitted.offsets.back()};
  EXPECT_EQ(committed.offsets, expected_visible_offsets);
  EXPECT_GT(committed.offsets.at(1), committed.offsets.front() + 1)
      << "Transactional hidden positions invalidate physical +1 consumers";
  EXPECT_EQ(boundary.offsets().committed_offset, start + 3);

  // A zero-wait commit returns before a Broker result is known. A new
  // incarnation must recover the atomic outcome, never guess from the ACKs.
  const BrokerRecords uncertain{{"uncertain-commit", "resolve-at-broker"}};
  stage_broker_transaction(*successor, *source_consumer, source,
                           start + kCommandCount, events, uncertain);
  const std::unique_ptr<RdKafka::Error> unknown(successor->commit_transaction(0));
  ASSERT_NE(unknown, nullptr) << "Commit timeout was not exercised";
  EXPECT_TRUE(unknown->is_retriable()) << unknown->str();
  successor.reset();
  auto recovered = initialized_transaction_producer(bootstrap, transaction_id);
  const auto resolved_offset = boundary.offsets().committed_offset;
  ASSERT_TRUE(resolved_offset == start + 3 ||
              resolved_offset == start + kCommandCount);
  if (resolved_offset == start + kCommandCount) {
    expected.insert(expected.end(), uncertain.begin(), uncertain.end());
  }
  EXPECT_EQ(observe("read_committed").records, expected);
  std::cout << "Timed commit result: " << unknown->str()
            << "; stable next offset: " << *resolved_offset << '\n';
  require_broker_success(source_consumer->close());
}

TEST(RdkafkaCppApiBrokerTest, AtomicPublisherInitializesOnlyWithPermissionAndFencesPredecessor) {
  const char* bootstrap = std::getenv("SIMPLEMATCH_KAFKA_CPP_API_SMOKE_BROKERS");
  const char* commands = std::getenv("SIMPLEMATCH_KAFKA_CPP_API_SMOKE_TOPIC");
  const char* events = std::getenv("SIMPLEMATCH_KAFKA_CPP_API_SMOKE_EVENTS_TOPIC");
  if (!bootstrap || !commands || !events || !*bootstrap || !*commands || !*events) {
    const char* required = std::getenv("SIMPLEMATCH_KAFKA_CPP_API_REQUIRE_FIXTURE");
    if ((required && std::string_view(required) == "1") || bootstrap || commands || events) {
      FAIL() << "Two run-owned Kafka topics are required for this witness";
    }
    GTEST_SKIP() << "No isolated Native transactional Broker fixture configured";
  }
  ASSERT_NE(std::string_view(commands), std::string_view(events));
  const std::string group = "simplematch-atomic-init-" + std::to_string(
      std::chrono::steady_clock::now().time_since_epoch().count());
  const DirectKafkaPartitionAssignment source{.topic = commands, .partition = 0};
  const DirectKafkaPartitionAssignment output{.topic = events, .partition = 0};
  constexpr auto kPoll = kBrokerOffsetPollTimeout;
  const auto deadline = [] {
    return std::chrono::steady_clock::now() +
           std::chrono::milliseconds(kBrokerTransactionDeadlineMs);
  };
  RdkafkaDirectPartitionKafkaConsumer boundary(bootstrap, group, kPoll);
  boundary.assign(source);
  const auto start = boundary.offsets().end_offset;
  RdkafkaMatchingEventPublisher seed(bootstrap, commands, std::chrono::seconds(5));
  for (std::int64_t index = 0; index < 2; ++index) {
    ASSERT_TRUE(seed.publish({.key = group + std::to_string(index), .partition_id = 0,
                              .source_input_offset = start + index,
                              .output_index = 0, .value = "command"}));
  }
  RdkafkaDirectPartitionKafkaConsumer output_boundary(bootstrap, group + "-output", kPoll);
  output_boundary.assign(output);
  const auto output_start = output_boundary.offsets().end_offset;
  auto predecessor_consumer = assigned_broker_consumer(bootstrap, group, source, start);
  // This independent fixture pins the actual stable ID, not a value read
  // from the adapter under test. Group/POD/session naming must not vary it.
  auto predecessor = initialized_transaction_producer(
      bootstrap, std::string("simplematch.matching:") + commands + ":0");
  stage_broker_transaction(*predecessor, *predecessor_consumer, source,
                           start + 1, events, {});
  const PartitionOwnershipIdentity identity{.partition_id = 0,
      .holder_identity = "atomic-init-owner", .trading_session_id = "fixture"};
  struct FixedLeaseClock final : LeaseMonotonicClock {
    [[nodiscard]] std::optional<std::chrono::steady_clock::time_point> now()
        const noexcept override {
      return std::chrono::steady_clock::time_point{};
    }
  } clock;
  auto permit = std::make_shared<LeaseFencedPartitionOwnershipPermit>(
      identity, std::chrono::seconds(kTestPermitDeadlineSeconds), clock);
  RdkafkaAtomicCommandPublisher denied(bootstrap, events, boundary, permit);
  EXPECT_FALSE(denied.initialize(deadline()));
  // Denial must not have fenced the predecessor or resolved its transaction.
  require_transaction_success(predecessor->commit_transaction(kBrokerTransactionDeadlineMs));
  ASSERT_EQ(boundary.offsets().committed_offset, start + 1);
  ASSERT_TRUE(permit->confirm_renewal(identity, std::chrono::steady_clock::time_point{}));
  EXPECT_FALSE(denied.initialize(deadline())) << "A denied instance must remain terminal";
  EXPECT_FALSE(denied.finish_for_handover());

  stage_broker_transaction(*predecessor, *predecessor_consumer, source,
                           start + 2, events, {{"pending", "not authoritative"}});
  RdkafkaAtomicCommandPublisher successor(bootstrap, events, boundary, permit);
  ASSERT_TRUE(successor.initialize(deadline()));
  EXPECT_EQ(boundary.offsets().committed_offset, start + 1);
  const std::unique_ptr<RdKafka::Error> fenced(
      predecessor->commit_transaction(kBrokerTransactionDeadlineMs));
  ASSERT_NE(fenced, nullptr);
  EXPECT_TRUE(fenced->is_fatal()) << fenced->str();
  auto observer = assigned_broker_consumer(bootstrap, group + "-observer", output, output_start);
  EXPECT_TRUE(read_broker_events(*observer).records.empty());
  EXPECT_TRUE(successor.finish_for_handover());
  EXPECT_FALSE(successor.finish_for_handover());
  require_broker_success(predecessor_consumer->close());
}

TEST(RdkafkaCppApiBrokerTest, AtomicPublisherCommitsCompleteBoundedCommandsAndRejectsFencedWriter) {
  const char* bootstrap = std::getenv("SIMPLEMATCH_KAFKA_CPP_API_SMOKE_BROKERS");
  const char* commands = std::getenv("SIMPLEMATCH_KAFKA_CPP_API_SMOKE_TOPIC");
  const char* events = std::getenv("SIMPLEMATCH_KAFKA_CPP_API_SMOKE_EVENTS_TOPIC");
  if (!bootstrap || !commands || !events || !*bootstrap || !*commands || !*events) {
    const char* required = std::getenv("SIMPLEMATCH_KAFKA_CPP_API_REQUIRE_FIXTURE");
    if ((required && std::string_view(required) == "1") || bootstrap || commands || events) {
      FAIL() << "Two run-owned Kafka topics are required for this witness";
    }
    GTEST_SKIP() << "No isolated Native transactional Broker fixture configured";
  }
  ASSERT_NE(std::string_view(commands), std::string_view(events));
  const std::string group = "simplematch-atomic-output-" + std::to_string(
      std::chrono::steady_clock::now().time_since_epoch().count());
  const DirectKafkaPartitionAssignment source{.topic = commands, .partition = 0};
  const DirectKafkaPartitionAssignment output{.topic = events, .partition = 0};
  constexpr auto kPoll = kBrokerOffsetPollTimeout;
  const auto deadline = [] {
    return std::chrono::steady_clock::now() +
           std::chrono::milliseconds(kBrokerTransactionDeadlineMs);
  };
  RdkafkaDirectPartitionKafkaConsumer boundary(bootstrap, group, kPoll);
  boundary.assign(source);
  const auto start = boundary.offsets().end_offset;
  RdkafkaMatchingEventPublisher seed(bootstrap, commands, std::chrono::seconds(5));
  for (std::int64_t index = 0; index < 4; ++index) {
    ASSERT_TRUE(seed.publish({.key = group + std::to_string(index), .partition_id = 0,
                              .source_input_offset = start + index,
                              .output_index = 0, .value = "command"}));
  }
  RdkafkaDirectPartitionKafkaConsumer output_boundary(bootstrap, group + "-output", kPoll);
  output_boundary.assign(output);
  const auto output_start = output_boundary.offsets().end_offset;
  constexpr std::size_t kManyOutputs = 1025;  // Exceeds the producer's 1024-slot bound.
  const auto observe = [&] {
    auto observer = assigned_broker_consumer(bootstrap, group + "-observer", output, output_start);
    return read_broker_events(*observer, kManyOutputs + kMaximumPollAttempts);
  };
  auto permit = std::make_shared<StaticPartitionOwnershipPermit>(PartitionOwnershipIdentity{
      .partition_id = 0, .holder_identity = "atomic-output-owner", .trading_session_id = "fixture"});
  RdkafkaAtomicCommandPublisher publisher(bootstrap, events, boundary, permit);
  ASSERT_TRUE(publisher.initialize(deadline()));
  ASSERT_TRUE(publisher.publish_command(start, {}, deadline())) << publisher.failure_reason();
  EXPECT_EQ(boundary.offsets().committed_offset, start + 1);
  EXPECT_TRUE(observe().records.empty());
  const std::array one{MatchingEventRecord{.key = std::string("one\0key", 7),
      .partition_id = 0, .source_input_offset = start + 1, .output_index = 0,
      .value = std::string("one\0value", 9)}};
  ASSERT_TRUE(publisher.publish_command(start + 1, one, deadline())) << publisher.failure_reason();
  EXPECT_EQ(boundary.offsets().committed_offset, start + 2);
  BrokerRecords expected{{one.front().key, one.front().value}};
  EXPECT_EQ(observe().records, expected);
  std::vector<MatchingEventRecord> many;
  for (std::size_t index = 0; index < kManyOutputs; ++index) {
    many.push_back({.key = "many-" + std::to_string(index), .partition_id = 0,
        .source_input_offset = start + 2, .output_index = static_cast<std::int32_t>(index),
        .value = "payload-" + std::to_string(index)});
    expected.emplace_back(many.back().key, many.back().value);
  }
  ASSERT_TRUE(publisher.publish_command(start + 2, many, deadline())) << publisher.failure_reason();
  ASSERT_EQ(boundary.offsets().committed_offset, start + 3);
  EXPECT_EQ(observe().records, expected);

  RdkafkaAtomicCommandPublisher premature(bootstrap, events, boundary, permit);
  EXPECT_FALSE(premature.publish_command(start + 3, {}, deadline()));
  EXPECT_FALSE(premature.initialize(deadline())) << "Invalid lifecycle must stay terminal";
  RdkafkaAtomicCommandPublisher successor(bootstrap, events, boundary, permit);
  ASSERT_TRUE(successor.initialize(deadline()));
  const std::array stale{MatchingEventRecord{.key = "stale", .partition_id = 0,
      .source_input_offset = start + 3, .output_index = 0, .value = "never authoritative"}};
  EXPECT_FALSE(publisher.publish_command(start + 3, stale, deadline()));
  EXPECT_FALSE(publisher.finish_for_handover());
  EXPECT_FALSE(publisher.initialize(deadline()));
  EXPECT_EQ(boundary.offsets().committed_offset, start + 3);
  EXPECT_EQ(observe().records, expected);
  ASSERT_TRUE(successor.publish_command(start + 3, {}, deadline())) << successor.failure_reason();
  ASSERT_EQ(boundary.offsets().committed_offset, start + 4);
  EXPECT_FALSE(successor.publish_command(start + 2, {}, deadline()));
  EXPECT_FALSE(successor.finish_for_handover());
  EXPECT_EQ(boundary.offsets().committed_offset, start + 4);
  EXPECT_EQ(observe().records, expected);
}

TEST(RdkafkaCppApiBrokerTest, ResolvesTransactionAfterNativePredecessorSigkill) {
  const char* bootstrap = std::getenv("SIMPLEMATCH_KAFKA_CPP_API_SMOKE_BROKERS");
  const char* commands = std::getenv("SIMPLEMATCH_KAFKA_CPP_API_SMOKE_TOPIC");
  const char* events = std::getenv("SIMPLEMATCH_KAFKA_CPP_API_SMOKE_EVENTS_TOPIC");
  if (!bootstrap || !commands || !events || !*bootstrap || !*commands || !*events) {
    const char* required = std::getenv("SIMPLEMATCH_KAFKA_CPP_API_REQUIRE_FIXTURE");
    if ((required && std::string_view(required) == "1") || bootstrap || commands || events) {
      FAIL() << "Two run-owned Kafka topics are required for this witness";
    }
    GTEST_SKIP() << "No isolated Native transactional Broker fixture configured";
  }
  ASSERT_NE(std::string_view(commands), std::string_view(events));
  const std::string identity = "native-killed-partition-0-" + std::string(commands);
  const std::string group = "simplematch-" + identity;
  const DirectKafkaPartitionAssignment source{.topic = commands, .partition = 0};
  const DirectKafkaPartitionAssignment output{.topic = events, .partition = 0};
  constexpr auto kPoll = kBrokerOffsetPollTimeout;
  RdkafkaDirectPartitionKafkaConsumer boundary(bootstrap, group, kPoll);
  boundary.assign(source);
  const auto start = boundary.offsets().end_offset;
  RdkafkaDirectPartitionKafkaConsumer output_boundary(bootstrap, group + "-output", kPoll);
  output_boundary.assign(output);
  const auto output_start = output_boundary.offsets().end_offset;
  const BrokerRecords pending{{"killed-predecessor", "never-authoritative"}};
  const BrokerRecords completed{{"recovered-command", "committed-once"}};

  // Execute the child in a fresh process, not in a fork of librdkafka's
  // running threads. Both processes derive the same run-owned identity.
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  ASSERT_EXIT((([&] {
    RdkafkaMatchingEventPublisher seed(bootstrap, commands, std::chrono::seconds(5));
    for (std::int64_t index = 0; index < kFixtureRecordCount; ++index) {
      if (!seed.publish({.key = identity + std::to_string(index),
                         .partition_id = 0,
                         .source_input_offset = start + index,
                         .output_index = 0,
                         .value = "command"})) {
        throw std::runtime_error("Cannot seed SIGKILL transaction fixture");
      }
    }
    auto consumer = assigned_broker_consumer(bootstrap, group, source, start);
    auto predecessor = initialized_transaction_producer(bootstrap, identity);
    stage_broker_transaction(*predecessor, *consumer, source, start + 1, events, {});
    require_transaction_success(predecessor->commit_transaction(kBrokerTransactionDeadlineMs));
    stage_broker_transaction(*predecessor, *consumer, source, start + kFixtureRecordCount,
                             events, pending);
    std::cerr << "predecessor output and offset staged" << std::endl;
    std::raise(SIGKILL);
  })()), ::testing::KilledBySignal(SIGKILL), "predecessor output and offset staged");

  auto successor = initialized_transaction_producer(bootstrap, identity);
  ASSERT_EQ(boundary.offsets().end_offset, start + kFixtureRecordCount);
  ASSERT_EQ(boundary.offsets().committed_offset, start + 1);
  auto committed = assigned_broker_consumer(bootstrap, group + "-observer", output, output_start);
  EXPECT_TRUE(read_broker_events(*committed).records.empty());
  auto physical = assigned_broker_consumer(bootstrap, group + "-physical", output,
                                            output_start, "read_uncommitted");
  EXPECT_EQ(read_broker_events(*physical).records, pending);
  auto source_consumer = assigned_broker_consumer(bootstrap, group, source, start + 1);
  stage_broker_transaction(*successor, *source_consumer, source,
                           start + kFixtureRecordCount, events, completed);
  require_transaction_success(successor->commit_transaction(kBrokerTransactionDeadlineMs));
  ASSERT_EQ(boundary.offsets().committed_offset, start + kFixtureRecordCount);
  committed = assigned_broker_consumer(bootstrap, group + "-observer", output, output_start);
  EXPECT_EQ(read_broker_events(*committed).records, completed);
  require_broker_success(source_consumer->close());
}

} // namespace
} // namespace simplematch::matching
