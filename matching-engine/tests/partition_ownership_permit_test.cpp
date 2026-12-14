#include "simplematch/matching/runtime/partition_ownership_permit.hpp"
#include "matching_test_support.hpp"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <initializer_list>
#include <optional>
#include <semaphore>
#include <thread>

namespace simplematch::matching {
namespace {

using namespace std::chrono_literals;

PartitionOwnershipIdentity expected_identity() {
  return {.partition_id = 0,
          .holder_identity = "matching-0:pod-uid-123",
          .trading_session_id = "2026-08-11-regular"};
}

class ManualLeaseClock final : public LeaseMonotonicClock {
 public:
  void advance(std::chrono::steady_clock::duration duration) noexcept {
    nanos_.fetch_add(
        std::chrono::duration_cast<std::chrono::nanoseconds>(duration).count(),
        std::memory_order_relaxed);
  }

  void set_unavailable(bool value) noexcept {
    unavailable_.store(value, std::memory_order_relaxed);
  }

  [[nodiscard]] std::size_t samples() const noexcept {
    return samples_.load(std::memory_order_relaxed);
  }

  [[nodiscard]] std::optional<std::chrono::steady_clock::time_point> now()
      const noexcept override {
    samples_.fetch_add(1, std::memory_order_relaxed);
    if (unavailable_.load(std::memory_order_relaxed)) {
      return std::nullopt;
    }
    return std::chrono::steady_clock::time_point(
        std::chrono::nanoseconds(nanos_.load(std::memory_order_relaxed)));
  }

 private:
  std::atomic<std::int64_t> nanos_;
  std::atomic<bool> unavailable_;
  mutable std::atomic<std::size_t> samples_;
};

TEST(LeaseFencedPartitionOwnershipPermitTest,
     SamplesClockOncePerDecisionExceptTerminalRenewal) {
  ManualLeaseClock clock;
  LeaseFencedPartitionOwnershipPermit permit(expected_identity(), 5s, clock);
  const std::chrono::steady_clock::time_point observed{};
  EXPECT_EQ(clock.samples(), 0U);
  EXPECT_EQ(permit.partition_id(), 0);
  EXPECT_EQ(clock.samples(), 0U);
  EXPECT_FALSE(permit.allows_processing());
  EXPECT_EQ(clock.samples(), 1U);
  EXPECT_FALSE(permit.try_begin_external_admission().has_value());
  EXPECT_EQ(clock.samples(), 2U);
  ASSERT_TRUE(permit.confirm_renewal(expected_identity(), observed));
  EXPECT_EQ(clock.samples(), 3U);
  clock.advance(1s);
  ASSERT_TRUE(permit.confirm_renewal_with_freshness(expected_identity(),
                                                    observed, observed, 5s));
  EXPECT_EQ(clock.samples(), 4U);
  permit.report_renewal_uncertainty(observed);
  EXPECT_EQ(clock.samples(), 5U);
  EXPECT_EQ(permit.status().state, PartitionOwnershipState::kLeaseUncertain);
  EXPECT_EQ(clock.samples(), 6U);
  EXPECT_TRUE(permit.allows_processing());
  EXPECT_EQ(clock.samples(), 7U);
  EXPECT_TRUE(permit.try_begin_external_admission().has_value());
  EXPECT_EQ(clock.samples(), 8U);
  clock.advance(5s);
  permit.evaluate_at(observed);
  EXPECT_EQ(clock.samples(), 9U);
  EXPECT_FALSE(permit.confirm_renewal(expected_identity(), observed));
  EXPECT_EQ(clock.samples(), 9U);
  EXPECT_FALSE(permit.confirm_renewal_with_freshness(expected_identity(),
                                                     observed, observed, 5s));
  EXPECT_EQ(clock.samples(), 9U);
  EXPECT_EQ(permit.status().reason, "LEASE_RENEWAL_UNCONFIRMED");
  EXPECT_EQ(clock.samples(), 10U);
}

TEST(LeaseFencedPartitionOwnershipPermitTest,
     IdentityMismatchPrecedesDeadlineAndClockFailure) {
  const std::chrono::steady_clock::time_point observed{};
  auto foreign = expected_identity();
  foreign.holder_identity = "replacement-pod";
  for (const bool unavailable : {false, true}) {
    SCOPED_TRACE(unavailable);
    ManualLeaseClock clock;
    LeaseFencedPartitionOwnershipPermit permit(expected_identity(), 5s, clock);
    ASSERT_TRUE(permit.confirm_renewal(expected_identity(), observed));
    clock.advance(5s);
    clock.set_unavailable(unavailable);
    EXPECT_FALSE(
        permit.confirm_renewal_with_freshness(foreign, observed, observed, 5s));
    EXPECT_EQ(clock.samples(), 1U);
    EXPECT_EQ(permit.status().reason, "LEASE_HOLDER_IDENTITY_MISMATCH");
    EXPECT_FALSE(permit.allows_processing());
    EXPECT_FALSE(permit.confirm_renewal(expected_identity(), observed));
    EXPECT_EQ(permit.status().reason, "LEASE_HOLDER_IDENTITY_MISMATCH");
  }
}

TEST(LeaseFencedPartitionOwnershipPermitTest,
     ExpiredDeadlinePrecedesStalePatchAndObservation) {
  ManualLeaseClock clock;
  LeaseFencedPartitionOwnershipPermit permit(expected_identity(), 5s, clock);
  const std::chrono::steady_clock::time_point observed{};
  ASSERT_TRUE(permit.confirm_renewal(expected_identity(), observed));
  permit.report_renewal_uncertainty(observed + 2s);
  clock.advance(5s);
  EXPECT_FALSE(permit.confirm_renewal_with_freshness(expected_identity(),
                                                     observed, observed, 5s));
  EXPECT_EQ(permit.status().reason, "LEASE_RENEWAL_UNCONFIRMED");
}

TEST(LeaseFencedPartitionOwnershipPermitTest,
     EqualRenewalObservationClearsUncertaintyButOlderOneDoesNot) {
  ManualLeaseClock clock;
  LeaseFencedPartitionOwnershipPermit permit(expected_identity(), 5s, clock);
  const std::chrono::steady_clock::time_point observed{};
  ASSERT_TRUE(permit.confirm_renewal(expected_identity(), observed));
  clock.advance(2s);
  permit.report_renewal_uncertainty(observed + 2s);
  permit.report_renewal_uncertainty(observed + 1s);
  EXPECT_FALSE(permit.confirm_renewal(expected_identity(), observed + 1s));
  EXPECT_EQ(permit.status().state, PartitionOwnershipState::kLeaseUncertain);
  EXPECT_TRUE(permit.allows_processing());
  EXPECT_TRUE(permit.confirm_renewal(expected_identity(), observed + 2s));
  EXPECT_EQ(permit.status().state, PartitionOwnershipState::kPermitted);
  clock.advance(5s - 1ns);
  EXPECT_TRUE(permit.try_begin_external_admission().has_value());
  clock.advance(1ns);
  EXPECT_FALSE(permit.allows_processing());
}

TEST(LeaseFencedPartitionOwnershipPermitTest,
     DeadlineRejectsProcessingAndExternalEffectsWithoutObserverCallback) {
  ManualLeaseClock clock;
  LeaseFencedPartitionOwnershipPermit permit(expected_identity(), 5s, clock);
  ASSERT_TRUE(permit.confirm_renewal(expected_identity(), {}));
  clock.advance(5s - 1ns);
  EXPECT_TRUE(permit.allows_processing());
  EXPECT_TRUE(permit.try_begin_external_admission().has_value());
  clock.advance(1ns);
  EXPECT_FALSE(permit.try_begin_external_admission().has_value());
  EXPECT_FALSE(permit.allows_processing());
  EXPECT_EQ(permit.status().state, PartitionOwnershipState::kSelfFenced);
  EXPECT_FALSE(permit.confirm_renewal(expected_identity(), {}));
}

TEST(LeaseFencedPartitionOwnershipPermitTest,
     SuccessfulRenewalMovesDeadlineButLateResponseCannotReviveIt) {
  ManualLeaseClock clock;
  LeaseFencedPartitionOwnershipPermit permit(expected_identity(), 5s, clock);
  ASSERT_TRUE(permit.confirm_renewal(expected_identity(), {}));
  clock.advance(2s);
  ASSERT_TRUE(permit.confirm_renewal(expected_identity(), {}));
  clock.advance(4s);
  EXPECT_TRUE(permit.allows_processing());
  clock.advance(1s);
  EXPECT_FALSE(permit.confirm_renewal(expected_identity(), {}));
  EXPECT_FALSE(permit.allows_processing());
}

TEST(LeaseFencedPartitionOwnershipPermitTest,
     UnavailableClockFailsClosedAndCannotBeRestoredByLateRenewal) {
  ManualLeaseClock clock;
  LeaseFencedPartitionOwnershipPermit permit(expected_identity(), 5s, clock);
  ASSERT_TRUE(permit.confirm_renewal(expected_identity(), {}));
  clock.set_unavailable(true);
  EXPECT_FALSE(permit.allows_processing());
  clock.set_unavailable(false);
  EXPECT_FALSE(permit.confirm_renewal(expected_identity(), {}));
  EXPECT_EQ(permit.status().state, PartitionOwnershipState::kSelfFenced);
}

TEST(LeaseFencedPartitionOwnershipPermitTest,
     BackwardClockPermanentlyRevokesOwnership) {
  ManualLeaseClock clock;
  LeaseFencedPartitionOwnershipPermit permit(expected_identity(), 5s, clock);
  ASSERT_TRUE(permit.confirm_renewal(expected_identity(), {}));
  clock.advance(2s);
  ASSERT_TRUE(permit.confirm_renewal(expected_identity(), {}));
  clock.advance(-1s);
  EXPECT_FALSE(permit.allows_processing());
  EXPECT_EQ(permit.status().reason, "LEASE_CLOCK_MOVED_BACKWARD");
}

TEST(LeaseFencedPartitionOwnershipPermitTest,
     RenewalTimestampSampledBeforeLockCannotExtendExpiredDeadline) {
  ManualLeaseClock clock;
  LeaseFencedPartitionOwnershipPermit permit(expected_identity(), 5s, clock);
  ASSERT_TRUE(permit.confirm_renewal(expected_identity(), {}));
  clock.advance(4s);
  auto admission = permit.try_begin_external_admission();
  ASSERT_TRUE(admission.has_value());

  std::binary_semaphore attempted{0};
  bool renewed = true;
  std::jthread renewer([&] {
    attempted.release();
    renewed = permit.confirm_renewal(
        expected_identity(), std::chrono::steady_clock::time_point{} + 4s);
  });
  attempted.acquire();
  clock.advance(1s);
  admission.reset();
  renewer.join();

  EXPECT_FALSE(renewed);
  EXPECT_EQ(permit.status().state, PartitionOwnershipState::kSelfFenced);
  EXPECT_FALSE(permit.try_begin_external_admission().has_value());
}

TEST(LeaseFencedPartitionOwnershipPermitTest,
     DelayedInitialLeaseResponseMustBeFreshAtActualPermitDecision) {
  ManualLeaseClock clock;
  const auto prepared_at = test_support::checked_optional(clock.now());
  LeaseFencedPartitionOwnershipPermit permit(expected_identity(), 5s, clock);

  // A response may have been validated earlier, before this thread was paused.
  clock.advance(5s);
  EXPECT_FALSE(permit.confirm_renewal_with_freshness(expected_identity(), {},
                                                     prepared_at, 5s));
  EXPECT_FALSE(permit.allows_processing());
  EXPECT_EQ(permit.status().state, PartitionOwnershipState::kSelfFenced);
  EXPECT_EQ(permit.status().reason, "LEASE_CONFIRMATION_STALE");
}

TEST(LeaseFencedPartitionOwnershipPermitTest,
     FreshInitialLeaseResponseMayConfirmWithinFiveSecondBudget) {
  ManualLeaseClock clock;
  const auto prepared_at = test_support::checked_optional(clock.now());
  LeaseFencedPartitionOwnershipPermit permit(expected_identity(), 5s, clock);
  clock.advance(5s - 1ns);
  EXPECT_TRUE(permit.confirm_renewal_with_freshness(expected_identity(), {},
                                                    prepared_at, 5s));
  EXPECT_TRUE(permit.allows_processing());
}

TEST(StaticPartitionOwnershipPermitTest,
     ExplicitStaticModeDoesNotInheritKubernetesRenewalDeadline) {
  StaticPartitionOwnershipPermit permit(expected_identity());
  EXPECT_EQ(permit.partition_id(), 0);
  EXPECT_TRUE(permit.allows_processing());
  EXPECT_TRUE(permit.try_begin_external_admission().has_value());
  EXPECT_EQ(permit.status().state, PartitionOwnershipState::kPermitted);
}

TEST(LeaseFencedPartitionOwnershipPermitTest, SelfFencesAfterFiveSecondsOfUnconfirmedRenewal) {
  const std::chrono::steady_clock::time_point started_at{};
  ManualLeaseClock clock;
  LeaseFencedPartitionOwnershipPermit permit(expected_identity(), 5s, clock);

  EXPECT_FALSE(permit.allows_processing());
  EXPECT_TRUE(permit.confirm_renewal(expected_identity(), started_at));
  EXPECT_TRUE(permit.allows_processing());

  permit.report_renewal_uncertainty(started_at);
  clock.advance(4s);
  permit.evaluate_at(started_at + 4s);
  EXPECT_TRUE(permit.allows_processing());

  clock.advance(1s);
  permit.evaluate_at(started_at + 5s);
  EXPECT_FALSE(permit.allows_processing());
  EXPECT_EQ(permit.status().state, PartitionOwnershipState::kSelfFenced);
  EXPECT_EQ(permit.status().reason, "LEASE_RENEWAL_UNCONFIRMED");
}

TEST(LeaseFencedPartitionOwnershipPermitTest,
     LateRenewalCannotBypassExpiredGracePeriod) {
  const std::chrono::steady_clock::time_point started_at{};
  ManualLeaseClock clock;
  LeaseFencedPartitionOwnershipPermit permit(expected_identity(), 5s, clock);

  ASSERT_TRUE(permit.confirm_renewal(expected_identity(), started_at));
  permit.report_renewal_uncertainty(started_at + 1s);
  ASSERT_TRUE(permit.allows_processing());

  clock.advance(6s);
  EXPECT_FALSE(permit.confirm_renewal(expected_identity(), started_at + 6s));
  EXPECT_EQ(permit.status().state, PartitionOwnershipState::kSelfFenced);
  EXPECT_EQ(permit.status().reason, "LEASE_RENEWAL_UNCONFIRMED");
  EXPECT_FALSE(permit.try_begin_external_admission().has_value());
  EXPECT_FALSE(permit.confirm_renewal(expected_identity(), started_at + 7s));
}

TEST(LeaseFencedPartitionOwnershipPermitTest,
     RenewalBeforeGraceDeadlineRestoresPermission) {
  const std::chrono::steady_clock::time_point started_at{};
  ManualLeaseClock clock;
  LeaseFencedPartitionOwnershipPermit permit(expected_identity(), 5s, clock);

  ASSERT_TRUE(permit.confirm_renewal(expected_identity(), started_at));
  permit.report_renewal_uncertainty(started_at + 1s);

  clock.advance(4s);
  EXPECT_TRUE(permit.confirm_renewal(expected_identity(), started_at + 4s));
  clock.advance(2s);
  permit.evaluate_at(started_at + 6s);
  EXPECT_TRUE(permit.allows_processing());
  EXPECT_EQ(permit.status().state, PartitionOwnershipState::kPermitted);
  EXPECT_EQ(permit.status().reason, "LEASE_RENEWED");
}

TEST(LeaseFencedPartitionOwnershipPermitTest,
     StaleRenewalCannotClearNewerUncertainty) {
  const std::chrono::steady_clock::time_point started_at{};
  ManualLeaseClock clock;
  LeaseFencedPartitionOwnershipPermit permit(expected_identity(), 5s, clock);

  ASSERT_TRUE(permit.confirm_renewal(expected_identity(), started_at));
  permit.report_renewal_uncertainty(started_at + 2s);

  EXPECT_FALSE(permit.confirm_renewal(expected_identity(), started_at + 1s));
  EXPECT_EQ(permit.status().state, PartitionOwnershipState::kLeaseUncertain);
  EXPECT_EQ(permit.status().reason, "LEASE_RENEWAL_UNCERTAIN");

  clock.advance(5s);
  permit.evaluate_at(started_at + 7s);
  EXPECT_EQ(permit.status().state, PartitionOwnershipState::kSelfFenced);
  EXPECT_EQ(permit.status().reason, "LEASE_RENEWAL_UNCONFIRMED");
}

TEST(LeaseFencedPartitionOwnershipPermitTest, InitialLeaseUncertaintyDoesNotPermitProcessing) {
  LeaseFencedPartitionOwnershipPermit permit(expected_identity(), 5s);
  const std::chrono::steady_clock::time_point started_at{};

  permit.report_renewal_uncertainty(started_at);
  permit.evaluate_at(started_at + 4s);

  EXPECT_FALSE(permit.allows_processing());
  EXPECT_EQ(permit.status().state, PartitionOwnershipState::kLeaseUncertain);
}

TEST(LeaseFencedPartitionOwnershipPermitTest, RefusesALeaseHeldByAnotherRuntimeIdentity) {
  LeaseFencedPartitionOwnershipPermit permit(expected_identity(), 5s);
  const PartitionOwnershipIdentity different_holder{
      .partition_id = 0,
      .holder_identity = "matching-0:pod-uid-replacement",
      .trading_session_id = "2026-08-11-regular"};

  EXPECT_FALSE(permit.confirm_renewal(different_holder, std::chrono::steady_clock::time_point{}));
  EXPECT_FALSE(permit.allows_processing());
  EXPECT_EQ(permit.status().state, PartitionOwnershipState::kSelfFenced);
  EXPECT_EQ(permit.status().reason, "LEASE_HOLDER_IDENTITY_MISMATCH");
  EXPECT_FALSE(permit.confirm_renewal(expected_identity(), std::chrono::steady_clock::time_point{}));
  EXPECT_EQ(permit.status().state, PartitionOwnershipState::kSelfFenced);
}

TEST(LeaseFencedPartitionOwnershipPermitTest,
     ControlledReleasePermanentlyRevokesLocalAdmission) {
  ManualLeaseClock clock;
  LeaseFencedPartitionOwnershipPermit permit(expected_identity(), 5s, clock);
  ASSERT_TRUE(permit.confirm_renewal(expected_identity(), {}));
  ASSERT_TRUE(permit.try_begin_external_admission().has_value());

  permit.revoke_for_shutdown();
  EXPECT_FALSE(permit.allows_processing());
  EXPECT_FALSE(permit.try_begin_external_admission().has_value());
  EXPECT_EQ(permit.status().state, PartitionOwnershipState::kSelfFenced);
  EXPECT_FALSE(permit.confirm_renewal(expected_identity(), {}));
}

TEST(LeaseFencedPartitionOwnershipPermitTest,
     ExternalAdmissionSerializesWithSelfFenceWithoutHoldingKafkaIo) {
  const std::chrono::steady_clock::time_point started_at{};
  ManualLeaseClock clock;
  LeaseFencedPartitionOwnershipPermit permit(expected_identity(), 5s, clock);
  ASSERT_TRUE(permit.confirm_renewal(expected_identity(), started_at));
  auto admission = permit.try_begin_external_admission();
  ASSERT_TRUE(admission.has_value());
  clock.advance(5s);

  std::binary_semaphore fence_attempted{0};
  std::binary_semaphore fence_completed{0};
  std::jthread fencer([&] {
    fence_attempted.release();
    permit.report_renewal_uncertainty(started_at);
    permit.evaluate_at(started_at + 5s);
    fence_completed.release();
  });
  const bool attempted = fence_attempted.try_acquire_for(2s);
  const bool completed_before_admission_release =
      fence_completed.try_acquire_for(50ms);
  admission.reset();
  fencer.join();

  EXPECT_TRUE(attempted);
  EXPECT_FALSE(completed_before_admission_release);
  EXPECT_EQ(permit.status().state, PartitionOwnershipState::kSelfFenced);
  EXPECT_FALSE(permit.try_begin_external_admission().has_value());
}

} // namespace
} // namespace simplematch::matching
