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

/** Certifies that Kubernetes observed the prior PID-1 process incarnation
 * terminate, and that this same Pod has a distinct running container. The
 * terminated container's message must exactly match the Lease holder. */
[[nodiscard]] bool certifies_same_pod_sigkill(
    const nlohmann::json& pod, std::string_view namespace_name,
    std::string_view previous_holder, std::string_view new_holder);

/** Refuses ambiguous or stale success responses before local ownership
 * admission. */
[[nodiscard]] bool valid_lease_update_response(
    const nlohmann::json& response, std::string_view expected_uid,
    std::string_view previous_resource_version,
    std::string_view expected_holder, std::string_view expected_renew_time);

/** Builds a UID/RV/observed-holder-conditional RFC 6902 PATCH. An initially
 * unheld Lease may omit holderIdentity. Invalid preconditions or transition
 * counts fail closed. */
[[nodiscard]] nlohmann::json make_conditional_lease_patch(
    std::string_view uid, std::string_view resource_version,
    std::string_view previous_holder, std::string_view desired_holder,
    std::string_view renewed_at, const nlohmann::json& previous_spec);

/** Release requires an exact current Lease object, version and holder; it is
 * never an expiry-based or unconditional takeover operation. */
[[nodiscard]] nlohmann::json make_conditional_lease_release_patch(
    std::string_view uid, std::string_view resource_version,
    std::string_view current_holder);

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
  ~KubernetesLeaseOwnershipAdapter();

  KubernetesLeaseOwnershipAdapter(const KubernetesLeaseOwnershipAdapter &) = delete;
  KubernetesLeaseOwnershipAdapter &operator=(const KubernetesLeaseOwnershipAdapter &) = delete;
  KubernetesLeaseOwnershipAdapter(KubernetesLeaseOwnershipAdapter&&) = delete;
  KubernetesLeaseOwnershipAdapter& operator=(KubernetesLeaseOwnershipAdapter&&) = delete;

  /** Attempts one GET/renew cycle and returns true only after the Lease is confirmed. */
  [[nodiscard]] bool refresh();

  /** One-shot controlled release after Kafka clients and owner threads stop.
   * Permanently revokes local admission before any network request. */
  [[nodiscard]] bool release_after_handover();

private:
  struct Implementation;
  [[nodiscard]] bool predecessor_terminated(std::string_view previous_holder);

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
