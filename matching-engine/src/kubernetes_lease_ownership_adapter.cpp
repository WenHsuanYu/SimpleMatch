#include "simplematch/matching/runtime/kubernetes_lease_ownership_adapter.hpp"

#include <curl/curl.h>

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

ForeignLeaseCandidate::ForeignLeaseCandidate(
    const LeaseMonotonicClock& clock,
    std::chrono::steady_clock::duration safe_wait)
    : clock_(clock), safe_wait_(safe_wait) {
  if (safe_wait_ <= std::chrono::steady_clock::duration::zero()) {
    throw std::invalid_argument(
        "foreign Lease waiting period must be positive");
  }
}

bool ForeignLeaseCandidate::ready(std::string_view complete_observation) {
  const auto now = clock_.now();
  if (!now.has_value() || complete_observation.empty()) {
    reset();
    return false;
  }
  if (!first_seen_at_.has_value() ||
      complete_observation != last_observation_ || *now < *first_seen_at_) {
    last_observation_ = complete_observation;
    first_seen_at_ = *now;
    return false;
  }
  return *now - *first_seen_at_ >= safe_wait_;
}

void ForeignLeaseCandidate::reset() noexcept {
  first_seen_at_.reset();
  last_observation_.clear();
}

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
  Json patch = Json::array(
      {{{"op", "test"}, {"path", "/metadata/uid"}, {"value", uid}},
       {{"op", "test"},
        {"path", "/metadata/resourceVersion"},
        {"value", resource_version}},
       {{"op", "add"},
        {"path", "/spec/holderIdentity"},
        {"value", desired_holder}},
       {{"op", "add"},
        {"path", "/spec/leaseDurationSeconds"},
        {"value", kPinnedLeaseDurationSeconds}},
       {{"op", "add"}, {"path", "/spec/renewTime"}, {"value", renewed_at}}});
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
    patch.push_back(
        {{"op", "add"}, {"path", "/spec/acquireTime"}, {"value", renewed_at}});
    patch.push_back({{"op", "add"},
                     {"path", "/spec/leaseTransitions"},
                     {"value", transitions + 1}});
  }
  return patch;
}

bool apply_lease_observation_for_patch(
    LeaseFencedPartitionOwnershipPermit& permit,
    const PartitionOwnershipIdentity& expected_identity,
    const KubernetesLeaseObservation& observation,
    std::chrono::steady_clock::time_point observed_at) {
  if (!observation.holder_identity.empty() &&
      observation.holder_identity != expected_identity.holder_identity) {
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

enum class AcquisitionDecision { kWait, kFence, kPatch };

// Observer-owned policy; used by the startup caller and then the single
// ownership observer. It does not grant local permission.
class AcquisitionPolicy final {
 public:
  void enable_takeover(std::chrono::milliseconds certified_margin) {
    candidate_ = std::make_unique<detail::ForeignLeaseCandidate>(
        system_lease_clock(),
        std::chrono::seconds(kPinnedLeaseDurationSeconds) + certified_margin);
  }

  [[nodiscard]] AcquisitionDecision observe(
      const detail::KubernetesLeaseObservation& observation,
      std::string_view expected_holder, const Json& complete_lease) {
    const auto& holder = observation.holder_identity;
    if (previously_confirmed_ && !holder.empty() && holder != expected_holder) {
      return AcquisitionDecision::kFence;
    }
    // First acquisition of any held record needs a local observation window,
    // including a record whose holder matches our expected identity.
    // Without a certified margin, no held record is claimable.
    if (!previously_confirmed_ && !holder.empty() &&
        (candidate_ == nullptr || !candidate_->ready(complete_lease.dump()))) {
      return AcquisitionDecision::kWait;
    }
    if (holder.empty()) {
      reset_candidate();
    }
    return AcquisitionDecision::kPatch;
  }

  void reset_candidate() noexcept {
    if (candidate_ != nullptr) {
      (*candidate_).reset();
    }
  }

  void record_confirmation() noexcept {
    previously_confirmed_ = true;
    reset_candidate();
  }

 private:
  bool previously_confirmed_{};
  std::unique_ptr<detail::ForeignLeaseCandidate> candidate_;
};

}  // namespace

struct KubernetesLeaseOwnershipAdapter::Implementation {
  CurlEasy curl{curl_easy_init()};
  AcquisitionPolicy acquisition;
};

KubernetesLeaseOwnershipAdapter::KubernetesLeaseOwnershipAdapter(
    LeaseFencedPartitionOwnershipPermit& permit,
    PartitionOwnershipIdentity expected_identity, std::string lease_name,
    std::string namespace_name, std::string api_server,
    std::string bearer_token, std::string ca_certificate_path,
    std::chrono::milliseconds request_timeout)
    : KubernetesLeaseOwnershipAdapter(
          permit, std::move(expected_identity), std::move(lease_name),
          std::move(namespace_name), std::move(api_server),
          std::move(bearer_token), std::move(ca_certificate_path),
          request_timeout, std::nullopt) {}

KubernetesLeaseOwnershipAdapter::KubernetesLeaseOwnershipAdapter(
    LeaseFencedPartitionOwnershipPermit& permit,
    PartitionOwnershipIdentity expected_identity, std::string lease_name,
    std::string namespace_name, std::string api_server,
    std::string bearer_token, std::string ca_certificate_path,
    std::chrono::milliseconds request_timeout,
    std::optional<std::chrono::milliseconds> certified_takeover_margin)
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
  if (certified_takeover_margin.has_value()) {
    if (*certified_takeover_margin <= std::chrono::milliseconds::zero() ||
        *certified_takeover_margin > std::chrono::hours(1)) {
      throw std::invalid_argument(
          "invalid certified Lease takeover safety margin");
    }
    implementation_->acquisition.enable_takeover(*certified_takeover_margin);
  }
}

KubernetesLeaseOwnershipAdapter::~KubernetesLeaseOwnershipAdapter() = default;

bool KubernetesLeaseOwnershipAdapter::refresh() {
  if (permit_.status().state == PartitionOwnershipState::kSelfFenced) {
    return false;
  }
  const auto attempt_started = observe_now();
  auto mark_uncertain = [this, attempt_started]() {
    implementation_->acquisition.reset_candidate();
    permit_.report_renewal_uncertainty(attempt_started.value);
    permit_.evaluate_at(observe_now().value);
    return false;
  };

  const std::string url = api_server_ + "/apis/coordination.k8s.io/v1/namespaces/" +
                          namespace_name_ + "/leases/" + lease_name_;
  std::string response;
  {
    CurlRequest request(implementation_->curl.get());
    request.add_header("Authorization: Bearer " + bearer_token_);
    request.add_header("Accept: application/json");
    if (request.configure(url, ca_certificate_path_, request_timeout_) !=
            CurlRequestResult::kSuccess ||
        request.perform(CurlRequestMethod::kGet) !=
            CurlRequestResult::kSuccess) {
      return mark_uncertain();
    }
    response = request.take_response();
  }

  Json lease;
  try {
    lease = Json::parse(response);
  } catch (const Json::exception &) {
    return mark_uncertain();
  }
  if (!lease.is_object() || !lease.contains("metadata") ||
      !lease.contains("spec")) {
    return mark_uncertain();
  }
  const Json& metadata = lease.at("metadata");
  const Json& spec = lease.at("spec");
  if (!metadata.is_object() || !spec.is_object()) {
    return mark_uncertain();
  }
  const auto resource_entry = metadata.find("resourceVersion");
  const auto uid_entry = metadata.find("uid");
  if (resource_entry == metadata.end() || !resource_entry->is_string() ||
      resource_entry->get_ref<const std::string&>().empty() ||
      uid_entry == metadata.end() || !uid_entry->is_string() ||
      uid_entry->get_ref<const std::string&>().empty()) {
    return mark_uncertain();
  }
  const std::string resource_version = resource_entry->get<std::string>();
  const std::string uid = uid_entry->get<std::string>();
  const auto observation = detail::inspect_kubernetes_lease_spec(spec, {});
  if (!observation.has_value()) {
    return mark_uncertain();
  }
  const std::string& holder = observation->holder_identity;
  switch (implementation_->acquisition.observe(
      *observation, expected_identity_.holder_identity, lease)) {
    case AcquisitionDecision::kFence:
      static_cast<void>(detail::apply_lease_observation_for_patch(
          permit_, expected_identity_, *observation, observe_now().value));
      return false;
    case AcquisitionDecision::kWait:
      permit_.report_renewal_uncertainty(attempt_started.value);
      return false;
    case AcquisitionDecision::kPatch:
      break;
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
        uid, resource_version, holder, expected_identity_.holder_identity,
        renewed_at, spec);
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
      !detail::valid_lease_update_response(updated, uid, resource_version,
                                           expected_identity_.holder_identity,
                                           renewed_at)) {
    return mark_uncertain();
  }
  if (!permit_.confirm_renewal_with_freshness(
          expected_identity_, observe_now().value, patch_prepared_at->value,
          kMaximumConfirmationAge)) {
    return false;
  }
  implementation_->acquisition.record_confirmation();
  return true;
}

} // namespace simplematch::matching
