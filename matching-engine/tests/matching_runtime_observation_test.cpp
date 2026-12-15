#include "simplematch/matching/runtime/matching_runtime_observation.hpp"

#include <gtest/gtest.h>

#include <chrono>
#include <cstddef>
#include <functional>
#include <future>
#include <nlohmann/json.hpp>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "simplematch/matching/runtime/matching_runtime.hpp"
#include "simplematch/matching/runtime/partition_ownership_permit.hpp"
#include "simplematch/matching/runtime/partition_replay_coordinator.hpp"

namespace simplematch::matching {
namespace {
constexpr auto kObservationFixturePartitionId = 4;
constexpr auto kFenceClockAdvanceSeconds = 5;
constexpr auto kExpiredPermitSampleSeconds = 6;

constexpr auto kFixtureInputCapacity = 8;
constexpr auto kFixtureOutputCapacity = 16;
constexpr std::size_t kFixturePendingPublicationCapacity = 819'201;
constexpr auto kFixtureCompletedOffset = 6;
constexpr auto kFixtureNextCommitOffset = 7;
constexpr auto kFixtureUpdatedAtEpochMs = 1'759'626'000'000;
constexpr auto kFixtureLeaseDeadlineSeconds = 5;
constexpr auto kObservationWaitTimeout = std::chrono::seconds{5};

class ObservationLeaseClock final : public LeaseMonotonicClock {
 public:
  void advance(std::chrono::steady_clock::duration elapsed) noexcept {
    elapsed_ += elapsed;
  }

  [[nodiscard]] std::optional<std::chrono::steady_clock::time_point> now()
      const noexcept override {
    return std::chrono::steady_clock::time_point(elapsed_);
  }

 private:
  std::chrono::steady_clock::duration elapsed_{};
};

MatchingRuntimeObservation valid_observation() {
  const std::string artifact_checksum(64, 'a');
  const std::string matching_image_digest = "sha256:" + std::string(64, 'b');
  return MatchingRuntimeObservation{
      .partition_id = kObservationFixturePartitionId,
      .owner_id = "matching-4:pod-uid",
      .artifact_id = "market-reference-2026-10-05",
      .identity =
          PinnedMatchingIdentity{
              .artifact_identity = "2026-10-05:" + artifact_checksum,
              .trading_session_id = "2026-10-05-regular",
              .routing_algorithm_version = "stable-least-loaded-v1",
              .matching_image_digest = matching_image_digest},
      .metrics =
          MatchingRuntimeMetrics{.input_capacity = kFixtureInputCapacity,
                                 .output_capacity = kFixtureOutputCapacity},
      .replay =
          PartitionReplayStatus{
              .state = PartitionSessionState::kOpen,
              .ownership = {.state = PartitionOwnershipState::kPermitted,
                            .reason = "LEASE_RENEWED"},
              .highest_contiguous_completed_offset = kFixtureCompletedOffset,
              .next_commit_offset = kFixtureNextCommitOffset,
              .pending_input_count = 0,
              .pending_publication_count = 0,
              .maximum_pending_publications = kFixturePendingPublicationCapacity,
              .reason = "READY"},
      .runtime_state = "READY",
      .updated_at_epoch_ms = kFixtureUpdatedAtEpochMs};
}

TEST(MatchingRuntimeObservationTest, ExposesIdentityOwnershipRecoveryAndProgress) {
  const auto observation = valid_observation();

  const auto encoded = nlohmann::json::parse(encode_matching_runtime_observation(observation));
  const auto &admission = encoded.at("admission");
  const auto &identity = admission.at("identity");

  EXPECT_EQ(admission.at("partition_id"), 4);
  EXPECT_EQ(admission.at("owner_id"), "matching-4:pod-uid");
  EXPECT_EQ(identity.at("artifact").at("id"), "market-reference-2026-10-05");
  EXPECT_EQ(identity.at("artifact").at("content_sha256"), std::string(64, 'a'));
  EXPECT_EQ(identity.at("trading_session_id"), "2026-10-05-regular");
  EXPECT_EQ(identity.at("matching_algorithm_version"), "stable-least-loaded-v1");
  EXPECT_TRUE(admission.at("ownership_permitted"));
  EXPECT_TRUE(admission.at("recovery_complete"));
  EXPECT_EQ(encoded.at("next_commit_offset"), 7);
  EXPECT_EQ(encoded.at("pending_publications_capacity"), 819'201);
  EXPECT_FALSE(encoded.contains("artifact_id"));
}

TEST(MatchingRuntimeObservationTest, PreservesSelfFencingDespiteACachedReadyState) {
  auto observation = valid_observation();
  observation.replay.ownership.state = PartitionOwnershipState::kSelfFenced;

  const auto encoded = nlohmann::json::parse(encode_matching_runtime_observation(observation));

  EXPECT_EQ(encoded.at("runtime_state"), "READY");
  EXPECT_FALSE(encoded.at("admission").at("ownership_permitted"));
}

TEST(MatchingRuntimeObservationTest, ReportsUnconfirmedOwnershipDuringProcessingGrace) {
  auto observation = valid_observation();
  const PartitionOwnershipIdentity identity{
      .partition_id = observation.partition_id,
      .holder_identity = observation.owner_id,
      .trading_session_id = observation.identity.trading_session_id};
  ObservationLeaseClock clock;
  LeaseFencedPartitionOwnershipPermit permit(
      identity, std::chrono::seconds{kFixtureLeaseDeadlineSeconds}, clock);
  const auto renewed_at = std::chrono::steady_clock::time_point{};
  ASSERT_TRUE(permit.confirm_renewal(identity, renewed_at));
  permit.report_renewal_uncertainty(renewed_at + std::chrono::seconds{1});
  ASSERT_TRUE(permit.allows_processing());
  observation.replay.ownership = permit.status();

  const auto encoded = nlohmann::json::parse(encode_matching_runtime_observation(observation));

  EXPECT_EQ(encoded.at("runtime_state"), "READY");
  EXPECT_FALSE(encoded.at("admission").at("ownership_permitted"));
  EXPECT_TRUE(encoded.at("admission").at("recovery_complete"));
  clock.advance(std::chrono::seconds{kFenceClockAdvanceSeconds});
  permit.evaluate_at(renewed_at + std::chrono::seconds{kExpiredPermitSampleSeconds});
  EXPECT_FALSE(permit.allows_processing());
}

TEST(MatchingRuntimeObservationTest, PreservesIncompleteRecoveryDespiteACachedReadyState) {
  auto observation = valid_observation();
  observation.replay.state = PartitionSessionState::kAwaitingOpen;

  const auto encoded = nlohmann::json::parse(encode_matching_runtime_observation(observation));

  EXPECT_EQ(encoded.at("runtime_state"), "READY");
  EXPECT_FALSE(encoded.at("admission").at("recovery_complete"));
}

TEST(MatchingRuntimeObservationTest, RejectsMalformedPinnedIdentity) {
  auto observation = valid_observation();
  observation.identity.artifact_identity = "2026-10-05:not-a-checksum";

  EXPECT_THROW(
      static_cast<void>(encode_matching_runtime_observation(observation)),
      std::invalid_argument);
}

TEST(MatchingRuntimeObservationTest, RejectsRetiredMatchingPartitions) {
  for (const auto partition : {5, 14}) {
    auto observation = valid_observation();
    observation.partition_id = partition;
    EXPECT_THROW(
        static_cast<void>(encode_matching_runtime_observation(observation)),
        std::invalid_argument);
  }
}

TEST(MatchingRuntimeObservationTest, InvalidatesStagedReadyAndPublishesOnlyLatest) {
  std::promise<void> staging;
  std::promise<void> resume;
  const auto resume_signal = resume.get_future().share();
  std::vector<MatchingRuntimeObservation> committed;
  MatchingRuntimeObservationPublisher publisher(
      [&](const MatchingRuntimeObservation& observation) {
        if (observation.updated_at_epoch_ms == kFixtureUpdatedAtEpochMs) {
          staging.set_value();
          if (resume_signal.wait_for(kObservationWaitTimeout) != std::future_status::ready) {
            throw std::runtime_error("Timed out awaiting observation test release");
          }
        }
        return [&, observation] { committed.push_back(observation); };
      });
  auto ready = valid_observation();
  publisher.offer(ready);
  const auto staged = staging.get_future().wait_for(kObservationWaitTimeout);
  if (staged != std::future_status::ready) {
    resume.set_value();
    FAIL() << "Observation was not staged";
  }
  ++ready.updated_at_epoch_ms;
  publisher.offer(ready);
  publisher.invalidate();
  auto terminal = ready;
  terminal.runtime_state = "FAILED";
  terminal.replay.ownership.state = PartitionOwnershipState::kSelfFenced;
  ++terminal.updated_at_epoch_ms;
  publisher.offer(terminal);
  resume.set_value();
  publisher.flush();
  ASSERT_EQ(committed.size(), 1U);
  EXPECT_EQ(committed.front().runtime_state, "FAILED");
  EXPECT_EQ(committed.front().updated_at_epoch_ms, terminal.updated_at_epoch_ms);
  EXPECT_EQ(committed.front().owner_id, terminal.owner_id);
  EXPECT_EQ(committed.front().replay.ownership.state, PartitionOwnershipState::kSelfFenced);
}

TEST(MatchingRuntimeObservationTest, PropagatesWriterFailureToOwner) {
  MatchingRuntimeObservationPublisher publisher(
      [](const MatchingRuntimeObservation&) -> std::function<void()> {
        throw std::runtime_error("injected observation write failure");
      });
  publisher.offer(valid_observation());
  EXPECT_THROW(publisher.flush(), std::runtime_error);
  EXPECT_THROW(publisher.check_failure(), std::runtime_error);
  EXPECT_THROW(publisher.offer(valid_observation()), std::runtime_error);
}

TEST(MatchingRuntimeObservationTest, OwnerFailureInvalidatesBeforeDriverTeardown) {
  std::promise<void> staging;
  std::promise<void> resume;
  const auto resume_signal = resume.get_future().share();
  std::vector<MatchingRuntimeObservation> committed;
  bool revoked = false;
  bool driver_destroyed = false;
  struct DriverLifetime {
    explicit DriverLifetime(std::function<void()> on_teardown)
        : teardown(std::move(on_teardown)) {}
    DriverLifetime(const DriverLifetime&) = delete;
    DriverLifetime& operator=(const DriverLifetime&) = delete;
    DriverLifetime(DriverLifetime&&) = delete;
    DriverLifetime& operator=(DriverLifetime&&) = delete;
    std::function<void()> teardown;
    ~DriverLifetime() { teardown(); }
  };

  try {
    MatchingRuntimeObservationPublisher publisher(
        [&](const MatchingRuntimeObservation& observation) {
          staging.set_value();
          if (resume_signal.wait_for(kObservationWaitTimeout) != std::future_status::ready) {
            throw std::runtime_error("Timed out awaiting driver teardown");
          }
          return [&, observation] { committed.push_back(observation); };
        });
    const DriverLifetime driver{[&] {
      EXPECT_TRUE(revoked);
      driver_destroyed = true;
      resume.set_value();
      try {
        publisher.flush();
        EXPECT_TRUE(committed.empty());
      } catch (const std::exception& failure) {
        ADD_FAILURE() << failure.what();
      }
    }};
    publisher.offer(valid_observation());
    if (staging.get_future().wait_for(kObservationWaitTimeout) != std::future_status::ready) {
      throw std::runtime_error("Observation was not staged");
    }
    publisher.run_owner(
        []() -> int { throw std::runtime_error("injected owner failure"); },
        [&] { revoked = true; });
    ADD_FAILURE() << "Owner failure was swallowed";
  } catch (const std::runtime_error& failure) {
    EXPECT_STREQ(failure.what(), "injected owner failure");
    EXPECT_TRUE(driver_destroyed);
    EXPECT_TRUE(committed.empty());
  }
}

TEST(MatchingRuntimeObservationTest, CoalescesRoutineSnapshotsWithoutRestamping) {
  std::promise<void> staging;
  std::promise<void> resume;
  const auto resume_signal = resume.get_future().share();
  std::vector<MatchingRuntimeObservation> committed;
  MatchingRuntimeObservationPublisher publisher(
      [&](const MatchingRuntimeObservation& observation) {
        if (observation.updated_at_epoch_ms == kFixtureUpdatedAtEpochMs) {
          staging.set_value();
          if (resume_signal.wait_for(kObservationWaitTimeout) != std::future_status::ready) {
            throw std::runtime_error("Timed out awaiting observation test release");
          }
        }
        return [&, observation] { committed.push_back(observation); };
      });
  auto snapshot = valid_observation();
  publisher.offer(snapshot);
  if (staging.get_future().wait_for(kObservationWaitTimeout) != std::future_status::ready) {
    resume.set_value();
    FAIL() << "Observation was not staged";
  }
  ++snapshot.updated_at_epoch_ms;
  publisher.offer(snapshot);
  ++snapshot.updated_at_epoch_ms;
  publisher.offer(snapshot);
  resume.set_value();
  publisher.flush();
  ASSERT_EQ(committed.size(), 2U);
  EXPECT_EQ(committed.front().updated_at_epoch_ms, kFixtureUpdatedAtEpochMs);
  EXPECT_EQ(committed.back().updated_at_epoch_ms, snapshot.updated_at_epoch_ms);
}

} // namespace
} // namespace simplematch::matching
