#include "simplematch/matching/runtime/partition_ownership_permit.hpp"

#include <gtest/gtest.h>

#include <chrono>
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

TEST(LeaseFencedPartitionOwnershipPermitTest, SelfFencesAfterFiveSecondsOfUnconfirmedRenewal) {
  const std::chrono::steady_clock::time_point started_at{};
  LeaseFencedPartitionOwnershipPermit permit(expected_identity(), 5s);

  EXPECT_FALSE(permit.allows_processing());
  EXPECT_TRUE(permit.confirm_renewal(expected_identity(), started_at));
  EXPECT_TRUE(permit.allows_processing());

  permit.report_renewal_uncertainty(started_at);
  permit.evaluate_at(started_at + 4s);
  EXPECT_TRUE(permit.allows_processing());

  permit.evaluate_at(started_at + 5s);
  EXPECT_FALSE(permit.allows_processing());
  EXPECT_EQ(permit.status().state, PartitionOwnershipState::kSelfFenced);
  EXPECT_EQ(permit.status().reason, "LEASE_RENEWAL_UNCONFIRMED");
}

TEST(LeaseFencedPartitionOwnershipPermitTest,
     LateRenewalCannotBypassExpiredGracePeriod) {
  const std::chrono::steady_clock::time_point started_at{};
  LeaseFencedPartitionOwnershipPermit permit(expected_identity(), 5s);

  ASSERT_TRUE(permit.confirm_renewal(expected_identity(), started_at));
  permit.report_renewal_uncertainty(started_at + 1s);
  ASSERT_TRUE(permit.allows_processing());

  EXPECT_FALSE(permit.confirm_renewal(expected_identity(), started_at + 6s));
  EXPECT_EQ(permit.status().state, PartitionOwnershipState::kSelfFenced);
  EXPECT_EQ(permit.status().reason, "LEASE_RENEWAL_UNCONFIRMED");
  EXPECT_FALSE(permit.try_begin_external_admission().has_value());
  EXPECT_FALSE(permit.confirm_renewal(expected_identity(), started_at + 7s));
}

TEST(LeaseFencedPartitionOwnershipPermitTest,
     RenewalBeforeGraceDeadlineRestoresPermission) {
  const std::chrono::steady_clock::time_point started_at{};
  LeaseFencedPartitionOwnershipPermit permit(expected_identity(), 5s);

  ASSERT_TRUE(permit.confirm_renewal(expected_identity(), started_at));
  permit.report_renewal_uncertainty(started_at + 1s);

  EXPECT_TRUE(permit.confirm_renewal(expected_identity(), started_at + 5s));
  permit.evaluate_at(started_at + 6s);
  EXPECT_TRUE(permit.allows_processing());
  EXPECT_EQ(permit.status().state, PartitionOwnershipState::kPermitted);
  EXPECT_EQ(permit.status().reason, "LEASE_RENEWED");
}

TEST(LeaseFencedPartitionOwnershipPermitTest,
     StaleRenewalCannotClearNewerUncertainty) {
  const std::chrono::steady_clock::time_point started_at{};
  LeaseFencedPartitionOwnershipPermit permit(expected_identity(), 5s);

  ASSERT_TRUE(permit.confirm_renewal(expected_identity(), started_at));
  permit.report_renewal_uncertainty(started_at + 2s);

  EXPECT_FALSE(permit.confirm_renewal(expected_identity(), started_at + 1s));
  EXPECT_EQ(permit.status().state, PartitionOwnershipState::kLeaseUncertain);
  EXPECT_EQ(permit.status().reason, "LEASE_RENEWAL_UNCERTAIN");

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
     ExternalAdmissionSerializesWithSelfFenceWithoutHoldingKafkaIo) {
  const std::chrono::steady_clock::time_point started_at{};
  LeaseFencedPartitionOwnershipPermit permit(expected_identity(), 5s);
  ASSERT_TRUE(permit.confirm_renewal(expected_identity(), started_at));
  auto admission = permit.try_begin_external_admission();
  ASSERT_TRUE(admission.has_value());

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
