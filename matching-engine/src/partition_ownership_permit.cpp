#include "simplematch/matching/runtime/partition_ownership_permit.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <ctime>
#include <limits>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <utility>

namespace simplematch::matching {
namespace {

// Preserve the distinct long and long long types used by timespec validation
// and the checked 64-bit multiplication; no clock-domain conversion occurs.
constexpr auto kTimespecNanosecondsPerSecond = 1000000000L;
constexpr auto kCheckedNanosecondsPerSecond = 1000000000LL;

bool valid_identity(const PartitionOwnershipIdentity &identity) {
  return identity.partition_id >= 0 && !identity.holder_identity.empty() &&
         !identity.trading_session_id.empty();
}

class LinuxBootTimeClock final : public LeaseMonotonicClock {
 public:
  [[nodiscard]] std::optional<std::chrono::steady_clock::time_point> now()
      const noexcept override {
#if defined(__linux__) && defined(CLOCK_BOOTTIME)
    timespec value{};
    if (clock_gettime(CLOCK_BOOTTIME, &value) != 0 || value.tv_sec < 0 ||
        value.tv_nsec < 0 || value.tv_nsec >= kTimespecNanosecondsPerSecond ||
        value.tv_sec >
            (std::numeric_limits<std::int64_t>::max() - value.tv_nsec) /
                kCheckedNanosecondsPerSecond) {
      return std::nullopt;
    }
    const auto nanos = (static_cast<std::int64_t>(value.tv_sec) *
                        kCheckedNanosecondsPerSecond) +
                       static_cast<std::int64_t>(value.tv_nsec);
    return std::chrono::steady_clock::time_point(
        std::chrono::nanoseconds(nanos));
#else
    return std::nullopt;
#endif
  }
};

} // namespace

const LeaseMonotonicClock& system_lease_clock() noexcept {
  static const LinuxBootTimeClock clock;
  return clock;
}

StaticPartitionOwnershipPermit::StaticPartitionOwnershipPermit(
    PartitionOwnershipIdentity identity)
    : identity_(std::move(identity)) {
  if (!valid_identity(identity_)) {
    throw std::invalid_argument("static ownership requires a valid identity");
  }
}

std::int32_t StaticPartitionOwnershipPermit::partition_id() const {
  return identity_.partition_id;
}

bool StaticPartitionOwnershipPermit::allows_processing() const { return true; }

PartitionOwnershipStatus StaticPartitionOwnershipPermit::status() const {
  return {.state = PartitionOwnershipState::kPermitted,
          .reason = "STATIC_OWNERSHIP_EXPLICITLY_CONFIRMED"};
}

LeaseFencedPartitionOwnershipPermit::LeaseFencedPartitionOwnershipPermit(
    PartitionOwnershipIdentity expected_identity,
    std::chrono::steady_clock::duration self_fence_after)
    : LeaseFencedPartitionOwnershipPermit(std::move(expected_identity),
                                          self_fence_after,
                                          system_lease_clock()) {}

LeaseFencedPartitionOwnershipPermit::LeaseFencedPartitionOwnershipPermit(
    PartitionOwnershipIdentity expected_identity,
    std::chrono::steady_clock::duration self_fence_after,
    const LeaseMonotonicClock& clock)
    : clock_(clock), policy_(std::move(expected_identity), self_fence_after) {}

bool LeaseFencedPartitionOwnershipPermit::confirm_renewal(
    const PartitionOwnershipIdentity& observed_identity,
    std::chrono::steady_clock::time_point observed_at) {
  return confirm_renewal_impl(observed_identity,
                              ObservationTimePoint{observed_at}, std::nullopt);
}

bool LeaseFencedPartitionOwnershipPermit::confirm_renewal_with_freshness(
    const PartitionOwnershipIdentity& observed_identity,
    std::chrono::steady_clock::time_point observed_at,
    std::chrono::steady_clock::time_point patch_prepared_at,
    std::chrono::steady_clock::duration maximum_confirmation_age) {
  return confirm_renewal_impl(observed_identity,
                              ObservationTimePoint{observed_at},
                              PatchFreshness{BootTimePoint{patch_prepared_at},
                                             maximum_confirmation_age});
}

bool LeaseFencedPartitionOwnershipPermit::confirm_renewal_impl(
    const PartitionOwnershipIdentity& observed_identity,
    ObservationTimePoint observed_at, std::optional<PatchFreshness> freshness) {
  std::scoped_lock const lock(mutex_);
  return policy_.confirm(observed_identity, observed_at, freshness, clock_);
}

void LeaseFencedPartitionOwnershipPermit::report_renewal_uncertainty(
    std::chrono::steady_clock::time_point observed_at) {
  std::scoped_lock const lock(mutex_);
  policy_.uncertain(ObservationTimePoint{observed_at}, clock_);
}

void LeaseFencedPartitionOwnershipPermit::evaluate_at(
    std::chrono::steady_clock::time_point /*observed_at*/) {
  std::scoped_lock const lock(mutex_);
  static_cast<void>(policy_.evaluate(clock_));
}

std::int32_t LeaseFencedPartitionOwnershipPermit::partition_id() const {
  return policy_.partition_id();
}

bool LeaseFencedPartitionOwnershipPermit::allows_processing() const {
  std::scoped_lock const lock(mutex_);
  return policy_.evaluate(clock_) && policy_.allows_admission();
}

std::optional<PartitionOwnershipPermit::ExternalAdmission>
LeaseFencedPartitionOwnershipPermit::try_begin_external_admission() const {
  std::unique_lock lock(mutex_);
  if (!policy_.evaluate(clock_) || !policy_.allows_admission()) {
    return std::nullopt;
  }
  return ExternalAdmission(std::move(lock));
}

PartitionOwnershipStatus LeaseFencedPartitionOwnershipPermit::status() const {
  std::scoped_lock const lock(mutex_);
  static_cast<void>(policy_.evaluate(clock_));
  return policy_.status();
}

void LeaseFencedPartitionOwnershipPermit::revoke_for_shutdown() {
  std::scoped_lock const lock(mutex_);
  policy_.revoke_for_shutdown();
}

LeaseFencedPartitionOwnershipPermit::OwnershipPolicy::OwnershipPolicy(
    PartitionOwnershipIdentity expected_identity,
    std::chrono::steady_clock::duration self_fence_after)
    : expected_identity_(std::move(expected_identity)),
      self_fence_after_(self_fence_after) {
  if (!valid_identity(expected_identity_) ||
      self_fence_after_ <= std::chrono::steady_clock::duration::zero()) {
    throw std::invalid_argument(
        "partition ownership permit requires a valid identity and deadline");
  }
}

bool LeaseFencedPartitionOwnershipPermit::OwnershipPolicy::confirm(
    const PartitionOwnershipIdentity& observed_identity,
    ObservationTimePoint observed_at, std::optional<PatchFreshness> freshness,
    const LeaseMonotonicClock& clock) {
  if (state_.load(std::memory_order_acquire) ==
      PartitionOwnershipState::kSelfFenced) {
    return false;
  }
  if (observed_identity != expected_identity_) {
    self_fence("LEASE_HOLDER_IDENTITY_MISMATCH");
    return false;
  }
  const auto confirmed_at = sample_boot_time(clock);
  if (!deadline_valid_at(confirmed_at) || !confirmed_at.has_value()) {
    return false;
  }
  if (freshness.has_value() &&
      (freshness->maximum_age <= std::chrono::steady_clock::duration::zero() ||
       *confirmed_at < freshness->prepared_at ||
       confirmed_at->elapsed_since(freshness->prepared_at) >=
           freshness->maximum_age)) {
    self_fence("LEASE_CONFIRMATION_STALE");
    return false;
  }
  if (latest_uncertainty_observed_at_.has_value() &&
      observed_at < *latest_uncertainty_observed_at_) {
    return false;
  }
  last_confirmed_at_ = *confirmed_at;
  latest_uncertainty_observed_at_.reset();
  reason_ = "LEASE_RENEWED";
  has_confirmed_renewal_.store(true, std::memory_order_release);
  state_.store(PartitionOwnershipState::kPermitted, std::memory_order_release);
  return true;
}

void LeaseFencedPartitionOwnershipPermit::OwnershipPolicy::uncertain(
    ObservationTimePoint observed_at, const LeaseMonotonicClock& clock) {
  if (!evaluate(clock) || state_.load(std::memory_order_acquire) ==
                              PartitionOwnershipState::kSelfFenced) {
    return;
  }
  if (!latest_uncertainty_observed_at_.has_value() ||
      observed_at > *latest_uncertainty_observed_at_) {
    latest_uncertainty_observed_at_ = observed_at;
  }
  reason_ = "LEASE_RENEWAL_UNCERTAIN";
  state_.store(PartitionOwnershipState::kLeaseUncertain,
               std::memory_order_release);
}

bool LeaseFencedPartitionOwnershipPermit::OwnershipPolicy::allows_admission()
    const {
  const auto state = state_.load(std::memory_order_acquire);
  const bool confirmed = has_confirmed_renewal_.load(std::memory_order_acquire);
  return state == PartitionOwnershipState::kPermitted ||
         (state == PartitionOwnershipState::kLeaseUncertain && confirmed);
}

PartitionOwnershipStatus
LeaseFencedPartitionOwnershipPermit::OwnershipPolicy::status() const {
  return {.state = state_.load(std::memory_order_acquire), .reason = reason_};
}

void LeaseFencedPartitionOwnershipPermit::OwnershipPolicy::revoke_for_shutdown() {
  self_fence("LEASE_HANDOVER_STARTED");
}

std::int32_t
LeaseFencedPartitionOwnershipPermit::OwnershipPolicy::partition_id() const {
  return expected_identity_.partition_id;
}

std::optional<LeaseFencedPartitionOwnershipPermit::BootTimePoint>
LeaseFencedPartitionOwnershipPermit::OwnershipPolicy::sample_boot_time(
    const LeaseMonotonicClock& clock) noexcept {
  const auto now = clock.now();
  if (!now.has_value()) {
    return std::nullopt;
  }
  return BootTimePoint{*now};
}

bool LeaseFencedPartitionOwnershipPermit::OwnershipPolicy::evaluate(
    const LeaseMonotonicClock& clock) const {
  return deadline_valid_at(sample_boot_time(clock));
}

bool LeaseFencedPartitionOwnershipPermit::OwnershipPolicy::deadline_valid_at(
    std::optional<BootTimePoint> now) const {
  if (state_.load(std::memory_order_acquire) ==
      PartitionOwnershipState::kSelfFenced) {
    return false;
  }
  if (!now.has_value()) {
    self_fence("LEASE_CLOCK_UNAVAILABLE");
    return false;
  }
  if (!last_confirmed_at_.has_value()) {
    return true;  // Awaiting first Lease confirmation; admission remains
                  // denied.
  }
  if (*now < *last_confirmed_at_) {
    self_fence("LEASE_CLOCK_MOVED_BACKWARD");
    return false;
  }
  if (now->elapsed_since(*last_confirmed_at_) >= self_fence_after_) {
    self_fence("LEASE_RENEWAL_UNCONFIRMED");
    return false;
  }
  return true;
}

void LeaseFencedPartitionOwnershipPermit::OwnershipPolicy::self_fence(
    std::string reason) const {
  state_.store(PartitionOwnershipState::kSelfFenced, std::memory_order_release);
  reason_ = std::move(reason);
}

} // namespace simplematch::matching
