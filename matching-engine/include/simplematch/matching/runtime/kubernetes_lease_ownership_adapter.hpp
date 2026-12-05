#pragma once

#include "simplematch/matching/runtime/partition_ownership_permit.hpp"

#include <chrono>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include <nlohmann/json_fwd.hpp>

namespace simplematch::matching {

namespace detail {

/** Conservative foreign-holder observation, measured only by local elapsed
 * time. */
class ForeignLeaseCandidate final {
 public:
  ForeignLeaseCandidate(const LeaseMonotonicClock& clock,
                        std::chrono::steady_clock::duration safe_wait);
  [[nodiscard]] bool ready(std::string_view complete_observation);
  void reset() noexcept;

 private:
  const LeaseMonotonicClock& clock_;
  std::chrono::steady_clock::duration safe_wait_;
  std::string last_observation_;
  std::optional<std::chrono::steady_clock::time_point> first_seen_at_;
};

/** Formats a Kubernetes Lease timestamp using RFC 3339 microsecond precision. */
std::string format_kubernetes_lease_timestamp(std::chrono::system_clock::time_point value);

/** Parses UTC RFC 3339, rounding sub-microsecond fractions up to protect Lease fencing. */
std::optional<std::chrono::system_clock::time_point> parse_kubernetes_lease_timestamp(
    std::string_view value);

/** Validates Lease holder and pinned duration. Only an unheld Lease is
 * immediately claimable; foreign renewTime is never expiry authority.
 * The now argument is retained for source compatibility. */
struct KubernetesLeaseObservation {
  std::string holder_identity;
  int duration_seconds;
  bool expired;
};

std::optional<KubernetesLeaseObservation> inspect_kubernetes_lease_spec(
    const nlohmann::json &spec, std::chrono::system_clock::time_point now);

/** Refuses ambiguous or stale success responses before local ownership
 * admission. */
[[nodiscard]] bool valid_lease_update_response(
    const nlohmann::json& response, std::string_view expected_uid,
    std::string_view previous_resource_version,
    std::string_view expected_holder, std::string_view expected_renew_time);

/** Builds an atomic UID/RV-conditional RFC 6902 PATCH. Throws on invalid
 * preconditions or transition count; the caller must fail closed. */
[[nodiscard]] nlohmann::json make_conditional_lease_patch(
    std::string_view uid, std::string_view resource_version,
    std::string_view previous_holder, std::string_view desired_holder,
    std::string_view renewed_at, const nlohmann::json& previous_spec);

/** A live foreign holder is terminal, not a transient renewal uncertainty. */
[[nodiscard]] bool apply_lease_observation_for_patch(
    LeaseFencedPartitionOwnershipPermit& permit,
    const PartitionOwnershipIdentity& expected_identity,
    const KubernetesLeaseObservation& observation,
    std::chrono::steady_clock::time_point observed_at);

} // namespace detail

/**
 * Renews one pre-created Kubernetes Lease and translates the result into a domain ownership
 * permit. Network calls are made by the runtime adapter, never by the matching core.
 */
class KubernetesLeaseOwnershipAdapter final {
public:
  KubernetesLeaseOwnershipAdapter(
      LeaseFencedPartitionOwnershipPermit &permit,
      PartitionOwnershipIdentity expected_identity,
      std::string lease_name,
      std::string namespace_name,
      std::string api_server,
      std::string bearer_token,
      std::string ca_certificate_path,
      std::chrono::milliseconds request_timeout);
  KubernetesLeaseOwnershipAdapter(
      LeaseFencedPartitionOwnershipPermit& permit,
      PartitionOwnershipIdentity expected_identity, std::string lease_name,
      std::string namespace_name, std::string api_server,
      std::string bearer_token, std::string ca_certificate_path,
      std::chrono::milliseconds request_timeout,
      std::optional<std::chrono::milliseconds> certified_takeover_margin);
  ~KubernetesLeaseOwnershipAdapter();

  KubernetesLeaseOwnershipAdapter(const KubernetesLeaseOwnershipAdapter &) = delete;
  KubernetesLeaseOwnershipAdapter &operator=(const KubernetesLeaseOwnershipAdapter &) = delete;
  KubernetesLeaseOwnershipAdapter(KubernetesLeaseOwnershipAdapter&&) = delete;
  KubernetesLeaseOwnershipAdapter& operator=(KubernetesLeaseOwnershipAdapter&&) = delete;

  /** Attempts one GET/renew cycle and returns true only after the Lease is confirmed. */
  [[nodiscard]] bool refresh();

private:
  struct Implementation;

  LeaseFencedPartitionOwnershipPermit &permit_;
  PartitionOwnershipIdentity expected_identity_;
  std::string lease_name_;
  std::string namespace_name_;
  std::string api_server_;
  std::string bearer_token_;
  std::string ca_certificate_path_;
  std::chrono::milliseconds request_timeout_;
  std::unique_ptr<Implementation> implementation_;
};

} // namespace simplematch::matching
