#pragma once

#include <atomic>
#include <chrono>
#include <compare>
#include <cstdint>
#include <mutex>
#include <optional>
#include <string>
#include <utility>

namespace simplematch::matching {

/** The lifecycle of the infrastructure-owned permit for one fixed Matching partition. */
enum class PartitionOwnershipState { kAwaitingLease, kPermitted, kLeaseUncertain, kSelfFenced };

/** The Lease facts that bind one permit to one Pod, partition, and trading session. */
struct PartitionOwnershipIdentity {
  std::int32_t partition_id;
  std::string holder_identity;
  std::string trading_session_id;

  bool operator==(const PartitionOwnershipIdentity &) const = default;
};

/** Readiness-safe state exported by the infrastructure adapter without Kubernetes API types. */
struct PartitionOwnershipStatus {
  PartitionOwnershipState state;
  std::string reason;

  bool operator==(const PartitionOwnershipStatus &) const = default;
};

/** Monotonic elapsed-time source. The borrowed instance must outlive its
 * permit. */
class LeaseMonotonicClock {
 public:
  LeaseMonotonicClock() = default;
  LeaseMonotonicClock(const LeaseMonotonicClock&) = default;
  LeaseMonotonicClock& operator=(const LeaseMonotonicClock&) = default;
  LeaseMonotonicClock(LeaseMonotonicClock&&) = default;
  LeaseMonotonicClock& operator=(LeaseMonotonicClock&&) = default;
  virtual ~LeaseMonotonicClock() = default;
  [[nodiscard]] virtual std::optional<std::chrono::steady_clock::time_point>
  now() const noexcept = 0;
};

/** Linux boot-time clock, including suspend; failure is never silently
 * downgraded. */
[[nodiscard]] const LeaseMonotonicClock& system_lease_clock() noexcept;

/**
 * Infrastructure-derived permission required before one runtime may process its fixed partition.
 *
 * <p>The matching core only reads this interface. A Kubernetes adapter translates Lease observations
 * into the concrete permit lifecycle and never exposes Kubernetes types to the core.</p>
 */
class PartitionOwnershipPermit {
public:
 /**
  * Short-lived ownership admission for an external effect. A concrete Lease
  * keeps its revocation mutex here only until the Supervisor admits or
  * denies the effect, never across Kafka I/O.
  */
 class ExternalAdmission final {
  public:
   explicit ExternalAdmission(std::unique_lock<std::mutex> lock) noexcept
       : lock_(std::move(lock)) {}
   ExternalAdmission(const ExternalAdmission&) = delete;
   ExternalAdmission& operator=(const ExternalAdmission&) = delete;
   ExternalAdmission(ExternalAdmission&&) noexcept = default;
   ExternalAdmission& operator=(ExternalAdmission&&) noexcept = default;
   ~ExternalAdmission() = default;

  private:
   std::unique_lock<std::mutex> lock_;
 };

  PartitionOwnershipPermit() = default;
  PartitionOwnershipPermit(const PartitionOwnershipPermit&) = default;
  PartitionOwnershipPermit& operator=(const PartitionOwnershipPermit&) = default;
  PartitionOwnershipPermit(PartitionOwnershipPermit&&) = default;
  PartitionOwnershipPermit& operator=(PartitionOwnershipPermit&&) = default;
  virtual ~PartitionOwnershipPermit() = default;

  [[nodiscard]] virtual std::int32_t partition_id() const = 0;
  [[nodiscard]] virtual bool allows_processing() const = 0;
  [[nodiscard]] virtual PartitionOwnershipStatus status() const = 0;

  // Existing immutable/test permits retain their snapshot semantics.
  // Concurrently revocable permits must override to serialize revocation
  // with the lifetime of the returned short critical-section guard.
  [[nodiscard]] virtual std::optional<ExternalAdmission>
  try_begin_external_admission() const {
    if (!allows_processing()) {
      return std::nullopt;
    }
    return ExternalAdmission(std::unique_lock<std::mutex>{});
  }
};

/** Explicitly configured static ownership; no Kubernetes renewal or timed
 * Lease. */
class StaticPartitionOwnershipPermit final : public PartitionOwnershipPermit {
 public:
  explicit StaticPartitionOwnershipPermit(PartitionOwnershipIdentity identity);
  [[nodiscard]] std::int32_t partition_id() const override;
  [[nodiscard]] bool allows_processing() const override;
  [[nodiscard]] PartitionOwnershipStatus status() const override;

 private:
  PartitionOwnershipIdentity identity_;
};

/**
 * Lease-observation adapter that self-fences one runtime after a bounded
 * renewal uncertainty.
 *
 * Every processing or external admission checks last-confirmed + deadline under
 * the revocation mutex, even if the observer never runs. Once fenced, renewal
 * cannot restore permission.
 */
class LeaseFencedPartitionOwnershipPermit final : public PartitionOwnershipPermit {
public:
  LeaseFencedPartitionOwnershipPermit(
      PartitionOwnershipIdentity expected_identity,
      std::chrono::steady_clock::duration self_fence_after);
  LeaseFencedPartitionOwnershipPermit(
      PartitionOwnershipIdentity expected_identity,
      std::chrono::steady_clock::duration self_fence_after,
      const LeaseMonotonicClock& clock);

  /** Records a confirmed renewal only when it still belongs to this runtime identity. */
  [[nodiscard]] bool confirm_renewal(
      const PartitionOwnershipIdentity &observed_identity,
      std::chrono::steady_clock::time_point observed_at);

  /** Validates PATCH freshness under the same mutex as ownership admission.
   * The timestamp must use this permit's clock source; a pre-lock freshness
   * check is insufficient for first acquisition after arbitrary descheduling.
   */
  [[nodiscard]] bool confirm_renewal_with_freshness(
      const PartitionOwnershipIdentity& observed_identity,
      std::chrono::steady_clock::time_point observed_at,
      std::chrono::steady_clock::time_point patch_prepared_at,
      std::chrono::steady_clock::duration maximum_confirmation_age);

  /** Reports unavailable renewal without extending the last-confirmed deadline.
   */
  void report_renewal_uncertainty(std::chrono::steady_clock::time_point observed_at);

  /** Optional eager deadline check; admissions always enforce it independently.
   */
  void evaluate_at(std::chrono::steady_clock::time_point observed_at);

  [[nodiscard]] std::int32_t partition_id() const override;
  [[nodiscard]] bool allows_processing() const override;
  [[nodiscard]] PartitionOwnershipStatus status() const override;
  [[nodiscard]] std::optional<ExternalAdmission> try_begin_external_admission()
      const override;

  /** Permanently denies local admission before a controlled Lease release.
   * A later stale renewal cannot restore this process's authority. */
  void revoke_for_shutdown();

 private:
  // The public clock seam uses steady_clock::time_point for both domains.
  // Keep elapsed BOOTTIME and observer ordering distinct inside the policy.
  struct BootTimePoint {
    std::chrono::steady_clock::time_point value;

    auto operator<=>(const BootTimePoint&) const = default;
    [[nodiscard]] std::chrono::steady_clock::duration elapsed_since(
        BootTimePoint earlier) const noexcept {
      return value - earlier.value;
    }
  };

  struct ObservationTimePoint {
    std::chrono::steady_clock::time_point value;

    auto operator<=>(const ObservationTimePoint&) const = default;
  };

  struct PatchFreshness {
    BootTimePoint prepared_at;
    std::chrono::steady_clock::duration maximum_age;
  };

  // Embedded policy state; callers hold the existing revocation mutex for
  // every operation except the immutable partition identity lookup.
  class OwnershipPolicy {
   public:
    OwnershipPolicy(PartitionOwnershipIdentity expected_identity,
                    std::chrono::steady_clock::duration self_fence_after);
    [[nodiscard]] bool confirm(
        const PartitionOwnershipIdentity& observed_identity,
        ObservationTimePoint observed_at,
        std::optional<PatchFreshness> freshness,
        const LeaseMonotonicClock& clock);
    void uncertain(ObservationTimePoint observed_at,
                   const LeaseMonotonicClock& clock);
    [[nodiscard]] bool evaluate(const LeaseMonotonicClock& clock) const;
    [[nodiscard]] bool allows_admission() const;
    [[nodiscard]] PartitionOwnershipStatus status() const;
    [[nodiscard]] std::int32_t partition_id() const;
    void revoke_for_shutdown();

   private:
    [[nodiscard]] static std::optional<BootTimePoint> sample_boot_time(
        const LeaseMonotonicClock& clock) noexcept;
    [[nodiscard]] bool deadline_valid_at(
        std::optional<BootTimePoint> now) const;
    void self_fence(std::string reason) const;

    PartitionOwnershipIdentity expected_identity_;
    std::chrono::steady_clock::duration self_fence_after_;
    std::optional<BootTimePoint> last_confirmed_at_;
    std::optional<ObservationTimePoint> latest_uncertainty_observed_at_;
    std::atomic<bool> has_confirmed_renewal_;
    mutable std::atomic<PartitionOwnershipState> state_{
        PartitionOwnershipState::kAwaitingLease};
    mutable std::string reason_{"LEASE_NOT_CONFIRMED"};
  };

  [[nodiscard]] bool confirm_renewal_impl(
      const PartitionOwnershipIdentity& observed_identity,
      ObservationTimePoint observed_at,
      std::optional<PatchFreshness> freshness);

  const LeaseMonotonicClock& clock_;
  mutable std::mutex mutex_;
  OwnershipPolicy policy_;
};

} // namespace simplematch::matching
