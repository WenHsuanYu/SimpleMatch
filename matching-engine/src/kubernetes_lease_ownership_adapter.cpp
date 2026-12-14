#include "simplematch/matching/runtime/kubernetes_lease_ownership_adapter.hpp"

#include <curl/curl.h>

#include <algorithm>
#include <chrono>
#include <climits>
#include <cstddef>
#include <cstdint>
#include <ctime>
#include <iomanip>
#include <limits>
#include <memory>
#include <nlohmann/json.hpp>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include "simplematch/matching/runtime/partition_ownership_permit.hpp"

namespace simplematch::matching {
namespace {

using Json = nlohmann::json;
using SystemTime = std::chrono::system_clock::time_point;

constexpr int kHttpOkStatus = 200;
constexpr int kHttpSuccessStatusUpperExclusive = 300;
constexpr std::size_t kMinimumUtcTimestampLength = 20;
constexpr std::size_t kYearSeparatorOffset = 4;
constexpr std::size_t kDaySeparatorOffset = 7;
constexpr std::size_t kDateTimeSeparatorOffset = 10;
constexpr std::size_t kHourSeparatorOffset = 13;
constexpr std::size_t kMinuteSeparatorOffset = 16;
constexpr std::size_t kUtcSuffixOffset = 19;
constexpr std::size_t kFractionalDigitStartOffset = 20;
constexpr std::size_t kMinimumFractionalLengthExclusive = 21;
constexpr int kDecimalRadix = 10;
constexpr int kMaximumUtcHour = 23;
constexpr int kMaximumUtcMinute = 59;
constexpr int kMaximumUtcSecond = 59;
constexpr int kMicrosecondDigits = 6;
constexpr int kPinnedLeaseDurationSeconds = 15;
constexpr std::size_t kProcessIncarnationHexDigits = 32;
constexpr std::size_t kCriContainerIdHexDigits = 64;
constexpr int kSigkillExitCode = 137;

struct CurlGlobalLifecycle {
  CurlGlobalLifecycle() {
    if (curl_global_init(CURL_GLOBAL_DEFAULT) != CURLE_OK) {
      throw std::runtime_error("The process could not initialize libcurl");
    }
  }

  CurlGlobalLifecycle(const CurlGlobalLifecycle&) = delete;
  CurlGlobalLifecycle& operator=(const CurlGlobalLifecycle&) = delete;
  CurlGlobalLifecycle(CurlGlobalLifecycle&&) = delete;
  CurlGlobalLifecycle& operator=(CurlGlobalLifecycle&&) = delete;

  ~CurlGlobalLifecycle() { curl_global_cleanup(); }
};

const CurlGlobalLifecycle kCurlGlobalLifecycle;

struct CurlEasyDeleter {
  void operator()(CURL* handle) const noexcept { curl_easy_cleanup(handle); }
};

struct CurlSlistDeleter {
  void operator()(curl_slist* headers) const noexcept {
    curl_slist_free_all(headers);
  }
};

using CurlEasy = std::unique_ptr<CURL, CurlEasyDeleter>;
using CurlHeaders = std::unique_ptr<curl_slist, CurlSlistDeleter>;

struct CurlResponseBuffer {
  std::string body;
  bool write_failed = false;
};

std::size_t append_response(char* data, std::size_t size, std::size_t count,
                            void* context) noexcept {
  auto& response = *static_cast<CurlResponseBuffer*>(context);
  if (count != 0 && size > std::numeric_limits<std::size_t>::max() / count) {
    response.write_failed = true;
    return 0;
  }
  const std::size_t bytes = size * count;
  if (bytes == 0) {
    return 0;
  }
  try {
    response.body.append(data, bytes);
  } catch (...) {
    // Report a failed transfer instead of unwinding through libcurl's C ABI.
    response.write_failed = true;
    return 0;
  }
  return bytes;
}

void append_header(CurlHeaders& headers, const std::string& value) {
  // libcurl returns the existing head for non-empty lists. On an empty list,
  // adopt the new head only after allocation succeeds.
  curl_slist* const appended = curl_slist_append(headers.get(), value.c_str());
  if (appended == nullptr) {
    throw std::runtime_error(
        "The Kubernetes Lease adapter could not allocate HTTP headers");
  }
  if (!headers) {
    headers.reset(appended);
  }
}

enum class CurlRequestResult : std::uint8_t {
  kSuccess,
  kSetupFailure,
  kCallbackFailure,
  kTransferFailure,
  kStatusFailure,
  kHttpFailure
};

enum class CurlRequestMethod : std::uint8_t { kGet, kPatch };

class CurlRequest final {
 public:
  explicit CurlRequest(CURL* handle) noexcept : handle_(handle) {
    curl_easy_reset(handle_);
  }

  CurlRequest(const CurlRequest&) = delete;
  CurlRequest& operator=(const CurlRequest&) = delete;
  CurlRequest(CurlRequest&&) = delete;
  CurlRequest& operator=(CurlRequest&&) = delete;

  ~CurlRequest() noexcept {
    // libcurl borrows the header list, callback context and PATCH body. Reset
    // all retained pointers before this request's owned buffers are destroyed.
    curl_easy_reset(handle_);
  }

  void add_header(const std::string& value) { append_header(headers_, value); }

  [[nodiscard]] CurlRequestResult configure(
      const std::string& url, const std::string& ca_certificate_path,
      std::chrono::milliseconds timeout,
      const std::string* patch_body = nullptr) {
    if (timeout <= std::chrono::milliseconds::zero() ||
        timeout.count() > LONG_MAX) {
      return CurlRequestResult::kSetupFailure;
    }
    const auto timeout_ms = static_cast<long>(timeout.count());
    if (curl_easy_setopt(handle_, CURLOPT_URL, url.c_str()) != CURLE_OK ||
        curl_easy_setopt(handle_, CURLOPT_WRITEFUNCTION, append_response) !=
            CURLE_OK ||
        curl_easy_setopt(handle_, CURLOPT_WRITEDATA, &response_) != CURLE_OK ||
        curl_easy_setopt(handle_, CURLOPT_TIMEOUT_MS, timeout_ms) != CURLE_OK ||
        curl_easy_setopt(handle_, CURLOPT_SSL_VERIFYPEER, 1L) != CURLE_OK ||
        curl_easy_setopt(handle_, CURLOPT_SSL_VERIFYHOST, 2L) != CURLE_OK) {
      return CurlRequestResult::kSetupFailure;
    }
    if (!ca_certificate_path.empty() &&
        curl_easy_setopt(handle_, CURLOPT_CAINFO,
                         ca_certificate_path.c_str()) != CURLE_OK) {
      return CurlRequestResult::kSetupFailure;
    }
    if (patch_body != nullptr) {
      if (patch_body->size() > static_cast<std::size_t>(LONG_MAX) ||
          curl_easy_setopt(handle_, CURLOPT_CUSTOMREQUEST, "PATCH") !=
              CURLE_OK ||
          curl_easy_setopt(handle_, CURLOPT_POSTFIELDS, patch_body->c_str()) !=
              CURLE_OK ||
          curl_easy_setopt(handle_, CURLOPT_POSTFIELDSIZE,
                           static_cast<long>(patch_body->size())) != CURLE_OK) {
        return CurlRequestResult::kSetupFailure;
      }
    }
    return curl_easy_setopt(handle_, CURLOPT_HTTPHEADER, headers_.get()) ==
                   CURLE_OK
               ? CurlRequestResult::kSuccess
               : CurlRequestResult::kSetupFailure;
  }

  [[nodiscard]] CurlRequestResult perform(CurlRequestMethod method) noexcept {
    const CURLcode transfer_result = curl_easy_perform(handle_);
    long status = 0;  // CURLINFO_RESPONSE_CODE requires a long* output.
    const CURLcode status_result =
        curl_easy_getinfo(handle_, CURLINFO_RESPONSE_CODE, &status);
    if (response_.write_failed) {
      return CurlRequestResult::kCallbackFailure;
    }
    if (transfer_result != CURLE_OK) {
      return CurlRequestResult::kTransferFailure;
    }
    if (status_result != CURLE_OK) {
      return CurlRequestResult::kStatusFailure;
    }
    if (method == CurlRequestMethod::kGet
            ? status != kHttpOkStatus
            : status < kHttpOkStatus ||
                  status >= kHttpSuccessStatusUpperExclusive) {
      return CurlRequestResult::kHttpFailure;
    }
    return CurlRequestResult::kSuccess;
  }

  [[nodiscard]] std::string take_response() noexcept {
    return std::move(response_.body);
  }

 private:
  CURL* handle_;  // Borrowed from Implementation; never owns the easy handle.
  CurlHeaders headers_;
  CurlResponseBuffer response_;
};

std::optional<unsigned> parse_timestamp_fraction(std::string_view value) {
  unsigned microseconds = 0;
  if (value[kUtcSuffixOffset] == 'Z') {
    if (value.size() != kMinimumUtcTimestampLength) {
      return std::nullopt;
    }
  } else if (value[kUtcSuffixOffset] == '.' &&
             value.size() > kMinimumFractionalLengthExclusive &&
             value.back() == 'Z') {
    std::size_t digits = 0;
    bool discarded_nonzero_digit = false;
    for (std::size_t index = kFractionalDigitStartOffset;
         index < value.size() - 1; ++index) {
      const char digit = value[index];
      if (digit < '0' || digit > '9') {
        return std::nullopt;
      }
      if (digits < kMicrosecondDigits) {
        microseconds =
            (microseconds * kDecimalRadix) + static_cast<unsigned>(digit - '0');
      } else if (digit != '0') {
        discarded_nonzero_digit = true;
      }
      ++digits;
    }
    while (digits < kMicrosecondDigits) {
      microseconds *= kDecimalRadix;
      ++digits;
    }
    if (discarded_nonzero_digit) {
      ++microseconds;
    }
  } else {
    return std::nullopt;
  }

  return microseconds;
}

std::optional<SystemTime> parse_timestamp(std::string_view value) {
  if (value.size() < kMinimumUtcTimestampLength || value[kYearSeparatorOffset] != '-' ||
      value[kDaySeparatorOffset] != '-' ||
      value[kDateTimeSeparatorOffset] != 'T' ||
      value[kHourSeparatorOffset] != ':' ||
      value[kMinuteSeparatorOffset] != ':') {
    return std::nullopt;
  }

  auto number_at = [value](std::size_t offset, std::size_t count) -> std::optional<unsigned> {
    unsigned result = 0;
    for (std::size_t index = offset; index < offset + count; ++index) {
      if (value[index] < '0' || value[index] > '9') {
        return std::nullopt;
      }
      result =
          (result * kDecimalRadix) + static_cast<unsigned>(value[index] - '0');
    }
    return result;
  };

  const auto year = number_at(0, 4);
  const auto month = number_at(5, 2);
  const auto day = number_at(8, 2);
  const auto hour = number_at(11, 2);
  const auto minute = number_at(14, 2);
  const auto second = number_at(17, 2);
  if (!year || !month || !day || !hour || !minute || !second ||
      *hour > kMaximumUtcHour || *minute > kMaximumUtcMinute ||
      *second > kMaximumUtcSecond) {
    return std::nullopt;
  }
  const std::chrono::year_month_day date{
      std::chrono::year{static_cast<int>(*year)}, std::chrono::month{*month},
      std::chrono::day{*day}};
  if (!date.ok()) {
    return std::nullopt;
  }

  const auto microseconds = parse_timestamp_fraction(value);
  if (!microseconds.has_value()) {
    return std::nullopt;
  }

  // Kubernetes emits microseconds. Round up a finer fraction so a competing
  // holder's Lease cannot be considered expired before its actual deadline.
  const auto timestamp = std::chrono::sys_days{date} + std::chrono::hours{*hour} +
                         std::chrono::minutes{*minute} + std::chrono::seconds{*second} +
                         std::chrono::microseconds{*microseconds};
  const auto min_time =
      std::chrono::time_point_cast<std::chrono::microseconds>(SystemTime::min());
  const auto max_time =
      std::chrono::time_point_cast<std::chrono::microseconds>(SystemTime::max());
  if (timestamp < min_time || timestamp > max_time) {
    return std::nullopt;
  }
  return std::chrono::time_point_cast<SystemTime::duration>(timestamp);
}

std::string format_timestamp(SystemTime value) {
  const auto seconds = std::chrono::time_point_cast<std::chrono::seconds>(value);
  const auto microseconds =
      std::chrono::duration_cast<std::chrono::microseconds>(value - seconds).count();
  const std::time_t calendar_time = std::chrono::system_clock::to_time_t(seconds);
  std::tm calendar{};
  if (gmtime_r(&calendar_time, &calendar) == nullptr) {
    throw std::runtime_error("The Kubernetes Lease adapter could not format a UTC timestamp");
  }
  std::ostringstream output;
  output << std::put_time(&calendar, "%Y-%m-%dT%H:%M:%S") << '.'
         << std::setfill('0') << std::setw(kMicrosecondDigits) << microseconds
         << 'Z';
  return output.str();
}

} // namespace

namespace detail {

std::string format_kubernetes_lease_timestamp(SystemTime value) {
  return format_timestamp(value);
}

std::optional<SystemTime> parse_kubernetes_lease_timestamp(std::string_view value) {
  return parse_timestamp(value);
}

std::optional<KubernetesLeaseObservation> inspect_kubernetes_lease_spec(
    const Json& spec, SystemTime /*now*/) {
  if (!spec.is_object()) {
    return std::nullopt;
  }
  std::string holder;
  if (const auto entry = spec.find("holderIdentity"); entry != spec.end()) {
    if (!entry->is_string()) {
      return std::nullopt;
    }
    holder = entry->get<std::string>();
  }

  const auto duration = spec.find("leaseDurationSeconds");
  if (duration == spec.end()) {
    return std::nullopt;
  }
  const bool pinned_duration =
      duration->is_number_unsigned()
          ? duration->get<std::uint64_t>() ==
                static_cast<std::uint64_t>(kPinnedLeaseDurationSeconds)
          : duration->is_number_integer() &&
                duration->get<std::int64_t>() == kPinnedLeaseDurationSeconds;
  if (!pinned_duration) {
    return std::nullopt;
  }

  std::optional<SystemTime> renewed_at;
  if (const auto entry = spec.find("renewTime"); entry != spec.end()) {
    if (!entry->is_string()) {
      return std::nullopt;
    }
    renewed_at = parse_kubernetes_lease_timestamp(entry->get<std::string>());
    if (!renewed_at.has_value()) {
      return std::nullopt;
    }
  }
  // An unheld Lease may lack renewTime; a held Lease without it has unknown expiry.
  if (!holder.empty() && !renewed_at.has_value()) {
    return std::nullopt;
  }
  // A foreign holder's wall-clock timestamp is never expiry authority.
  const bool expired = holder.empty();
  return KubernetesLeaseObservation{.holder_identity = holder,
                                    .duration_seconds = kPinnedLeaseDurationSeconds,
                                    .expired = expired};
}

namespace {

bool lowercase_hex(std::string_view value, std::size_t size) {
  return value.size() == size && std::all_of(value.begin(), value.end(), [](char digit) {
    return (digit >= '0' && digit <= '9') ||
           (digit >= 'a' && digit <= 'f');
  });
}

bool valid_incarnation_lineage(std::string_view previous, std::string_view current) {
  const auto first = current.find(':');
  const auto second = current.find(':', first == std::string_view::npos ? 0 : first + 1);
  if (first == std::string_view::npos || first == 0 ||
      second == std::string_view::npos || second == first + 1 ||
      current.find(':', second + 1) != std::string_view::npos ||
      previous == current || previous.size() != current.size() ||
      previous.substr(0, second + 1) != current.substr(0, second + 1)) {
    return false;
  }
  return lowercase_hex(previous.substr(second + 1), kProcessIncarnationHexDigits) &&
         lowercase_hex(current.substr(second + 1), kProcessIncarnationHexDigits);
}

bool valid_matching_container_spec(const Json& spec) {
  if (!spec.is_object() || spec.value("shareProcessNamespace", false) ||
      spec.value("nodeName", std::string{}).empty()) {
    return false;
  }
  const auto& containers = spec.at("containers");
  if (!containers.is_array()) {
    return false;
  }
  std::size_t count = 0;
  for (const auto& container : containers) {
    if (container.value("name", std::string{}) != "matching") {
      continue;
    }
    ++count;
    if (container.value("terminationMessagePath", std::string{}) !=
            "/dev/termination-log" ||
        container.value("terminationMessagePolicy", std::string{}) != "File" ||
        container.at("command") != Json::array({"/app/simplematch-matching"})) {
      return false;
    }
  }
  return count == 1;
}

bool valid_matching_container_status(const Json& status, std::string_view previous) {
  if (status.value("phase", std::string{}) != "Running") {
    return false;
  }
  const auto& containers = status.at("containerStatuses");
  if (!containers.is_array()) {
    return false;
  }
  const Json* matching = nullptr;
  for (const auto& container : containers) {
    if (container.value("name", std::string{}) == "matching") {
      if (matching != nullptr) {
        return false;
      }
      matching = &container;
    }
  }
  if (matching == nullptr || matching->at("restartCount").get<int>() < 1) {
    return false;
  }
  const auto& terminated = matching->at("lastState").at("terminated");
  if (terminated.value("message", std::string{}) != previous ||
      terminated.value("exitCode", -1) != kSigkillExitCode ||
      terminated.value("reason", std::string{}) != "Error") {
    return false;
  }
  const auto old_id = terminated.value("containerID", std::string{});
  const auto new_id = matching->value("containerID", std::string{});
  constexpr std::string_view scheme = "containerd://";
  if (!old_id.starts_with(scheme) || !new_id.starts_with(scheme) ||
      !lowercase_hex(std::string_view(old_id).substr(scheme.size()), kCriContainerIdHexDigits) ||
      !lowercase_hex(std::string_view(new_id).substr(scheme.size()), kCriContainerIdHexDigits) ||
      old_id == new_id) {
    return false;
  }
  const auto old_start = parse_timestamp(terminated.value("startedAt", std::string{}));
  const auto old_end = parse_timestamp(terminated.value("finishedAt", std::string{}));
  const auto new_start = parse_timestamp(matching->at("state").at("running")
                                             .value("startedAt", std::string{}));
  return old_start && old_end && new_start && *old_start <= *old_end &&
         *old_end <= *new_start;
}

}  // namespace

bool certifies_same_pod_sigkill(
    const Json& pod, std::string_view namespace_name,
    std::string_view previous_holder, std::string_view new_holder) {
  if (!valid_incarnation_lineage(previous_holder, new_holder)) {
    return false;
  }
  const auto first = new_holder.find(':');
  const auto second = new_holder.find(':', first + 1);
  try {
    const auto& metadata = pod.at("metadata");
    if (!metadata.is_object() ||
        metadata.value("name", std::string{}) != new_holder.substr(0, first) ||
        metadata.value("namespace", std::string{}) != namespace_name ||
        metadata.value("uid", std::string{}) !=
            new_holder.substr(first + 1, second - first - 1) ||
        (metadata.contains("deletionTimestamp") &&
         !metadata.at("deletionTimestamp").is_null())) {
      return false;
    }
    return valid_matching_container_spec(pod.at("spec")) &&
           valid_matching_container_status(pod.at("status"), previous_holder);
  } catch (const Json::exception&) {
    return false;
  }
}

bool valid_lease_update_response(const Json& response,
                                 std::string_view expected_uid,
                                 std::string_view previous_resource_version,
                                 std::string_view expected_holder,
                                 std::string_view expected_renew_time) {
  if (!response.is_object() || !response.contains("metadata") ||
      !response.contains("spec")) {
    return false;
  }
  const Json& metadata = response.at("metadata");
  const Json& spec = response.at("spec");
  if (!metadata.is_object() || !spec.is_object()) {
    return false;
  }
  const auto uid = metadata.find("uid");
  const auto version = metadata.find("resourceVersion");
  const auto holder = spec.find("holderIdentity");
  const auto duration = spec.find("leaseDurationSeconds");
  const auto renewal = spec.find("renewTime");
  if (uid == metadata.end() || !uid->is_string() ||
      uid->get_ref<const std::string&>() != expected_uid ||
      version == metadata.end() || !version->is_string() ||
      version->get_ref<const std::string&>().empty() ||
      version->get_ref<const std::string&>() == previous_resource_version ||
      holder == spec.end() || !holder->is_string() ||
      holder->get_ref<const std::string&>() != expected_holder ||
      duration == spec.end() || !duration->is_number_integer() ||
      *duration != kPinnedLeaseDurationSeconds || renewal == spec.end() ||
      !renewal->is_string()) {
    return false;
  }
  const auto returned_at =
      parse_kubernetes_lease_timestamp(renewal->get_ref<const std::string&>());
  const auto expected_at =
      parse_kubernetes_lease_timestamp(expected_renew_time);
  return returned_at.has_value() && expected_at.has_value() &&
         *returned_at == *expected_at;
}

namespace {

// The two operations below are the only API operations that construct a
// Lease JSON Patch. Keep RFC 6902 serialization separate from ownership policy.
void append_lease_patch_operation(Json& patch, std::string_view operation,
                                  std::string_view path, const Json& value) {
  patch.push_back(Json{{"op", operation}, {"path", path}, {"value", value}});
}

Json lease_version_preconditions(std::string_view uid,
                                 std::string_view resource_version) {
  Json patch = Json::array();
  append_lease_patch_operation(patch, "test", "/metadata/uid", uid);
  append_lease_patch_operation(
      patch, "test", "/metadata/resourceVersion", resource_version);
  return patch;
}

}  // namespace

Json make_conditional_lease_patch(std::string_view uid,
                                  std::string_view resource_version,
                                  std::string_view previous_holder,
                                  std::string_view desired_holder,
                                  std::string_view renewed_at,
                                  const Json& previous_spec) {
  if (uid.empty() || resource_version.empty() || desired_holder.empty() ||
      !previous_spec.is_object()) {
    throw std::invalid_argument(
        "incomplete conditional Lease PATCH preconditions");
  }
  Json patch = lease_version_preconditions(uid, resource_version);
  const auto previous_entry = previous_spec.find("holderIdentity");
  if (previous_entry == previous_spec.end()) {
    if (!previous_holder.empty()) {
      throw std::invalid_argument("held Lease is missing its previous holder");
    }
  } else {
    if (!previous_entry->is_string() ||
        previous_entry->get_ref<const std::string&>() != previous_holder) {
      throw std::invalid_argument("Lease previous holder differs from observation");
    }
    append_lease_patch_operation(
        patch, "test", "/spec/holderIdentity", previous_holder);
  }
  // RFC 6902 add also replaces an existing object member; unlike replace,
  // it works when an unheld Lease omits holderIdentity or renewTime.
  append_lease_patch_operation(patch, "add", "/spec/holderIdentity", desired_holder);
  append_lease_patch_operation(
      patch, "add", "/spec/leaseDurationSeconds", kPinnedLeaseDurationSeconds);
  append_lease_patch_operation(patch, "add", "/spec/renewTime", renewed_at);
  if (previous_holder != desired_holder) {
    std::int64_t transitions = 0;
    if (const auto entry = previous_spec.find("leaseTransitions");
        entry != previous_spec.end()) {
      if (entry->is_number_unsigned()) {
        const auto value = entry->get<std::uint64_t>();
        if (value >= static_cast<std::uint64_t>(
                         std::numeric_limits<std::int32_t>::max())) {
          throw std::invalid_argument(
              "Lease transitions exceed the supported range");
        }
        transitions = static_cast<std::int64_t>(value);
      } else if (entry->is_number_integer()) {
        const auto value = entry->get<std::int64_t>();
        if (value < 0 || value >= std::numeric_limits<std::int32_t>::max()) {
          throw std::invalid_argument(
              "Lease transitions exceed the supported range");
        }
        transitions = value;
      } else {
        throw std::invalid_argument(
            "invalid Kubernetes Lease transition counter");
      }
    }
    append_lease_patch_operation(patch, "add", "/spec/acquireTime", renewed_at);
    append_lease_patch_operation(
        patch, "add", "/spec/leaseTransitions", transitions + 1);
  }
  return patch;
}

Json make_conditional_lease_release_patch(
    std::string_view uid, std::string_view resource_version,
    std::string_view current_holder) {
  if (uid.empty() || resource_version.empty() || current_holder.empty()) {
    throw std::invalid_argument("incomplete conditional Lease release preconditions");
  }
  Json patch = lease_version_preconditions(uid, resource_version);
  append_lease_patch_operation(
      patch, "test", "/spec/holderIdentity", current_holder);
  append_lease_patch_operation(patch, "replace", "/spec/holderIdentity", "");
  return patch;
}

bool apply_lease_observation_for_patch(
    LeaseFencedPartitionOwnershipPermit& permit,
    const PartitionOwnershipIdentity& expected_identity,
    const KubernetesLeaseObservation& observation,
    std::chrono::steady_clock::time_point observed_at) {
  if (observation.holder_identity.empty()) {
    // Once confirmed, observing an unheld Lease means authority changed
    // without this owner's controlled release. Never reacquire implicitly.
    permit.revoke_for_shutdown();
    return false;
  }
  if (observation.holder_identity != expected_identity.holder_identity) {
    return permit.confirm_renewal(
        PartitionOwnershipIdentity{
            .partition_id = expected_identity.partition_id,
            .holder_identity = observation.holder_identity,
            .trading_session_id = expected_identity.trading_session_id},
        observed_at);
  }
  return true;
}

} // namespace detail

namespace {

// Observation ordering and Lease freshness use distinct clock domains even
// though their public interfaces use the same chrono representation.
struct ObservationTime {
  std::chrono::steady_clock::time_point value;
};

struct BootTime {
  std::chrono::steady_clock::time_point value;
};

[[nodiscard]] ObservationTime observe_now() noexcept {
  return ObservationTime{std::chrono::steady_clock::now()};
}

[[nodiscard]] std::optional<BootTime> boot_time_now() noexcept {
  const auto now = system_lease_clock().now();
  if (!now.has_value()) {
    return std::nullopt;
  }
  return BootTime{*now};
}

constexpr auto kMaximumConfirmationAge = std::chrono::seconds(5);

[[nodiscard]] bool is_fresh(BootTime prepared_at,
                            std::optional<BootTime> observed_at) noexcept {
  return observed_at.has_value() && observed_at->value >= prepared_at.value &&
         observed_at->value - prepared_at.value < kMaximumConfirmationAge;
}

struct LeaseSnapshot {
  std::string uid;
  std::string resource_version;
  Json spec;
  detail::KubernetesLeaseObservation observation;
};

[[nodiscard]] std::optional<LeaseSnapshot> parse_lease_snapshot(const Json& lease) {
  if (!lease.is_object()) {
    return std::nullopt;
  }
  const auto metadata = lease.find("metadata");
  const auto spec = lease.find("spec");
  if (metadata == lease.end() || !metadata->is_object() ||
      spec == lease.end() || !spec->is_object()) {
    return std::nullopt;
  }
  const auto uid = metadata->find("uid");
  const auto resource_version = metadata->find("resourceVersion");
  if (uid == metadata->end() || !uid->is_string() ||
      uid->get_ref<const std::string&>().empty() ||
      resource_version == metadata->end() || !resource_version->is_string() ||
      resource_version->get_ref<const std::string&>().empty()) {
    return std::nullopt;
  }
  const auto observation = detail::inspect_kubernetes_lease_spec(*spec, {});
  if (!observation.has_value()) {
    return std::nullopt;
  }
  return LeaseSnapshot{uid->get<std::string>(),
                       resource_version->get<std::string>(), *spec, *observation};
}

}  // namespace

struct KubernetesLeaseOwnershipAdapter::Implementation {
  CurlEasy curl{curl_easy_init()};
  bool previously_confirmed{};

  [[nodiscard]] std::optional<Json> get_document(
      const std::string& url, const std::string& bearer_token,
      const std::string& ca_certificate_path,
      std::chrono::milliseconds request_timeout) {
    CurlRequest request(curl.get());
    request.add_header("Authorization: Bearer " + bearer_token);
    request.add_header("Accept: application/json");
    if (request.configure(url, ca_certificate_path, request_timeout) !=
            CurlRequestResult::kSuccess ||
        request.perform(CurlRequestMethod::kGet) !=
            CurlRequestResult::kSuccess) {
      return std::nullopt;
    }
    try {
      return Json::parse(request.take_response());
    } catch (const Json::exception&) {
      return std::nullopt;
    }
  }
};

KubernetesLeaseOwnershipAdapter::KubernetesLeaseOwnershipAdapter(
    LeaseFencedPartitionOwnershipPermit& permit,
    PartitionOwnershipIdentity expected_identity, std::string lease_name,
    std::string namespace_name, std::string api_server,
    std::string bearer_token, std::string ca_certificate_path,
    std::chrono::milliseconds request_timeout)
    : permit_(permit),
      expected_identity_(std::move(expected_identity)),
      lease_name_(std::move(lease_name)),
      namespace_name_(std::move(namespace_name)),
      api_server_(std::move(api_server)),
      bearer_token_(std::move(bearer_token)),
      ca_certificate_path_(std::move(ca_certificate_path)),
      request_timeout_(request_timeout),
      implementation_(std::make_unique<Implementation>()) {
  if (expected_identity_.partition_id < 0 ||
      expected_identity_.holder_identity.empty() ||
      expected_identity_.trading_session_id.empty() || lease_name_.empty() ||
      namespace_name_.empty() || api_server_.empty() || bearer_token_.empty() ||
      request_timeout_ <= std::chrono::milliseconds::zero() ||
      request_timeout_.count() > LONG_MAX || implementation_->curl == nullptr) {
    throw std::invalid_argument(
        "Kubernetes Lease adapter requires identity, connection, timeout, and "
        "HTTP handle");
  }
  if (!api_server_.starts_with("https://")) {
    throw std::invalid_argument("Kubernetes API server must use HTTPS");
  }
}

KubernetesLeaseOwnershipAdapter::~KubernetesLeaseOwnershipAdapter() = default;

bool KubernetesLeaseOwnershipAdapter::predecessor_terminated(
    std::string_view previous_holder) {
  const auto delimiter = expected_identity_.holder_identity.find(':');
  if (delimiter == std::string::npos || delimiter == 0) {
    return false;
  }
  const std::string pod_name = expected_identity_.holder_identity.substr(0, delimiter);
  const std::string url = api_server_ + "/api/v1/namespaces/" +
                          namespace_name_ + "/pods/" + pod_name;
  const auto pod = implementation_->get_document(
      url, bearer_token_, ca_certificate_path_, request_timeout_);
  return pod.has_value() && detail::certifies_same_pod_sigkill(
                                *pod, namespace_name_, previous_holder,
                                expected_identity_.holder_identity);
}

bool KubernetesLeaseOwnershipAdapter::release_after_handover() {
  const auto state = permit_.status().state;
  if (state == PartitionOwnershipState::kSelfFenced) {
    return false;
  }
  // This is deliberately irreversible even when ownership is uncertain or
  // the apiserver response is lost. A cannot renew or publish after attempting
  // release, and must never infer that a timed-out PATCH did not take effect.
  permit_.revoke_for_shutdown();
  if (state != PartitionOwnershipState::kPermitted) {
    return false;
  }
  const std::string url = api_server_ + "/apis/coordination.k8s.io/v1/namespaces/" +
                          namespace_name_ + "/leases/" + lease_name_;
  const auto response = implementation_->get_document(
      url, bearer_token_, ca_certificate_path_, request_timeout_);
  if (!response.has_value()) {
    return false;
  }
  try {
    const auto record = parse_lease_snapshot(*response);
    if (!record.has_value() ||
        record->observation.holder_identity != expected_identity_.holder_identity) {
      return false;
    }
    const std::string body =
        detail::make_conditional_lease_release_patch(
            record->uid, record->resource_version,
            expected_identity_.holder_identity).dump();
    std::string patch_response;
    {
      CurlRequest request(implementation_->curl.get());
      request.add_header("Authorization: Bearer " + bearer_token_);
      request.add_header("Accept: application/json");
      request.add_header("Content-Type: application/json-patch+json");
      if (request.configure(url, ca_certificate_path_, request_timeout_, &body) !=
              CurlRequestResult::kSuccess ||
          request.perform(CurlRequestMethod::kPatch) !=
              CurlRequestResult::kSuccess) {
        return false;
      }
      patch_response = request.take_response();
    }
    const Json updated = Json::parse(patch_response);
    if (!updated.is_object() || !updated.contains("metadata") ||
        !updated.contains("spec") || !updated.at("metadata").is_object() ||
        !updated.at("spec").is_object()) {
      return false;
    }
    const Json& returned_metadata = updated.at("metadata");
    const auto returned_uid = returned_metadata.value("uid", std::string{});
    const auto returned_version =
        returned_metadata.value("resourceVersion", std::string{});
    const auto released = detail::inspect_kubernetes_lease_spec(updated.at("spec"), {});
    return returned_uid == record->uid && !returned_version.empty() &&
           returned_version != record->resource_version && released.has_value() &&
           released->holder_identity.empty();
  } catch (const Json::exception&) {
    return false;
  } catch (const std::invalid_argument&) {
    return false;
  }
}

bool KubernetesLeaseOwnershipAdapter::refresh() {
  if (permit_.status().state == PartitionOwnershipState::kSelfFenced) {
    return false;
  }
  const auto attempt_started = observe_now();
  auto mark_uncertain = [this, attempt_started]() {
    permit_.report_renewal_uncertainty(attempt_started.value);
    permit_.evaluate_at(observe_now().value);
    return false;
  };

  const std::string url = api_server_ + "/apis/coordination.k8s.io/v1/namespaces/" +
                          namespace_name_ + "/leases/" + lease_name_;
  const auto lease = implementation_->get_document(
      url, bearer_token_, ca_certificate_path_, request_timeout_);
  if (!lease.has_value()) {
    return mark_uncertain();
  }
  const auto record = parse_lease_snapshot(*lease);
  if (!record.has_value()) {
    return mark_uncertain();
  }
  const std::string& holder = record->observation.holder_identity;
  if (implementation_->previously_confirmed &&
      holder != expected_identity_.holder_identity) {
    static_cast<void>(detail::apply_lease_observation_for_patch(
        permit_, expected_identity_, record->observation, observe_now().value));
    return false;
  }
  // A new process may not renew even a same-name held Lease without an
  // attested predecessor. Elapsed time and Lease expiry are not evidence.
  if (!implementation_->previously_confirmed && !holder.empty() &&
      !predecessor_terminated(holder)) {
    return mark_uncertain();
  }

  // Begin the freshness budget before sampling renewTime and constructing the
  // PATCH, so even a pause before transport cannot publish a stale renewal.
  const auto patch_prepared_at = boot_time_now();
  if (!patch_prepared_at.has_value()) {
    return mark_uncertain();
  }
  const auto renewed_at = format_timestamp(std::chrono::system_clock::now());
  Json patch;
  try {
    patch = detail::make_conditional_lease_patch(
        record->uid, record->resource_version, holder,
        expected_identity_.holder_identity, renewed_at, record->spec);
  } catch (const std::invalid_argument&) {
    return mark_uncertain();
  }
  const std::string patch_body = patch.dump();
  if (patch_body.size() > static_cast<std::size_t>(LONG_MAX)) {
    return mark_uncertain();
  }
  const auto patch_dispatched = boot_time_now();
  if (!is_fresh(*patch_prepared_at, patch_dispatched) ||
      permit_.status().state == PartitionOwnershipState::kSelfFenced) {
    return mark_uncertain();
  }
  std::string patch_response;
  {
    CurlRequest request(implementation_->curl.get());
    request.add_header("Authorization: Bearer " + bearer_token_);
    request.add_header("Accept: application/json");
    request.add_header("Content-Type: application/json-patch+json");
    if (request.configure(url, ca_certificate_path_, request_timeout_,
                          &patch_body) != CurlRequestResult::kSuccess ||
        request.perform(CurlRequestMethod::kPatch) !=
            CurlRequestResult::kSuccess) {
      return mark_uncertain();
    }
    patch_response = request.take_response();
  }
  Json updated;
  try {
    updated = Json::parse(patch_response);
  } catch (const Json::exception&) {
    return mark_uncertain();
  }
  const auto confirmed_at = boot_time_now();
  if (!is_fresh(*patch_prepared_at, confirmed_at) ||
      !detail::valid_lease_update_response(updated, record->uid, record->resource_version,
                                           expected_identity_.holder_identity,
                                           renewed_at)) {
    return mark_uncertain();
  }
  if (!permit_.confirm_renewal_with_freshness(
          expected_identity_, observe_now().value, patch_prepared_at->value,
          kMaximumConfirmationAge)) {
    return false;
  }
  implementation_->previously_confirmed = true;
  return true;
}

} // namespace simplematch::matching
