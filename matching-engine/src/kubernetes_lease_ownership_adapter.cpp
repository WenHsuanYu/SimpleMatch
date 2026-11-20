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

namespace simplematch::matching {
namespace {

using Json = nlohmann::json;
using SystemTime = std::chrono::system_clock::time_point;

struct CurlGlobalLifecycle {
  CurlGlobalLifecycle() {
    if (curl_global_init(CURL_GLOBAL_DEFAULT) != CURLE_OK) {
      throw std::runtime_error("unable to initialize libcurl");
    }
  }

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
        "unable to allocate Kubernetes Lease HTTP headers");
  }
  if (headers.get() != appended) {
    static_cast<void>(headers.release());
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
    if (method == CurlRequestMethod::kGet ? status != 200
                                          : status < 200 || status >= 300) {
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

std::optional<SystemTime> parse_timestamp(std::string_view value) {
  if (value.size() < 20 || value[4] != '-' || value[7] != '-' || value[10] != 'T' ||
      value[13] != ':' || value[16] != ':') {
    return std::nullopt;
  }

  auto number_at = [value](std::size_t offset, std::size_t count) -> std::optional<unsigned> {
    unsigned result = 0;
    for (std::size_t index = offset; index < offset + count; ++index) {
      if (value[index] < '0' || value[index] > '9') {
        return std::nullopt;
      }
      result = (result * 10) + static_cast<unsigned>(value[index] - '0');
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
      *hour > 23 || *minute > 59 || *second > 59) {
    return std::nullopt;
  }
  const std::chrono::year_month_day date{
      std::chrono::year{static_cast<int>(*year)}, std::chrono::month{*month},
      std::chrono::day{*day}};
  if (!date.ok()) {
    return std::nullopt;
  }

  unsigned microseconds = 0;
  if (value[19] == 'Z') {
    if (value.size() != 20) {
      return std::nullopt;
    }
  } else if (value[19] == '.' && value.size() > 21 && value.back() == 'Z') {
    std::size_t digits = 0;
    bool discarded_nonzero_digit = false;
    for (std::size_t index = 20; index < value.size() - 1; ++index) {
      const char digit = value[index];
      if (digit < '0' || digit > '9') {
        return std::nullopt;
      }
      if (digits < 6) {
        microseconds = (microseconds * 10) + static_cast<unsigned>(digit - '0');
      } else if (digit != '0') {
        discarded_nonzero_digit = true;
      }
      ++digits;
    }
    while (digits < 6) {
      microseconds *= 10;
      ++digits;
    }
    if (discarded_nonzero_digit) {
      ++microseconds;
    }
  } else {
    return std::nullopt;
  }

  // Kubernetes emits microseconds. Round up a finer fraction so a competing
  // holder's Lease cannot be considered expired before its actual deadline.
  const auto timestamp = std::chrono::sys_days{date} + std::chrono::hours{*hour} +
                         std::chrono::minutes{*minute} + std::chrono::seconds{*second} +
                         std::chrono::microseconds{microseconds};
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
    throw std::runtime_error("unable to format Kubernetes Lease timestamp");
  }
  std::ostringstream output;
  output << std::put_time(&calendar, "%Y-%m-%dT%H:%M:%S") << '.' << std::setfill('0')
         << std::setw(6) << microseconds << 'Z';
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
    const Json &spec, SystemTime now) {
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

  int duration_seconds = 15;
  if (const auto entry = spec.find("leaseDurationSeconds"); entry != spec.end()) {
    if (entry->is_number_unsigned()) {
      const auto duration = entry->get<std::uint64_t>();
      if (duration == 0 || duration > static_cast<std::uint64_t>(std::numeric_limits<int>::max())) {
        return std::nullopt;
      }
      duration_seconds = static_cast<int>(duration);
    } else if (entry->is_number_integer()) {
      const auto duration = entry->get<std::int64_t>();
      if (duration <= 0 || duration > std::numeric_limits<int>::max()) {
        return std::nullopt;
      }
      duration_seconds = static_cast<int>(duration);
    } else {
      return std::nullopt;
    }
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
  const bool expired = holder.empty() ||
      std::chrono::floor<std::chrono::microseconds>(now) >=
          std::chrono::time_point_cast<std::chrono::microseconds>(*renewed_at) +
              std::chrono::seconds(duration_seconds);
  return KubernetesLeaseObservation{.holder_identity = holder,
                                    .duration_seconds = duration_seconds,
                                    .expired = expired};
}

bool apply_lease_observation_for_patch(
    LeaseFencedPartitionOwnershipPermit& permit,
    const PartitionOwnershipIdentity& expected_identity,
    const KubernetesLeaseObservation& observation,
    std::chrono::steady_clock::time_point observed_at) {
  if (!observation.holder_identity.empty() &&
      observation.holder_identity != expected_identity.holder_identity &&
      !observation.expired) {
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

struct KubernetesLeaseOwnershipAdapter::Implementation {
  CurlEasy curl{curl_easy_init()};
};

KubernetesLeaseOwnershipAdapter::KubernetesLeaseOwnershipAdapter(
    LeaseFencedPartitionOwnershipPermit &permit,
    PartitionOwnershipIdentity expected_identity,
    std::string lease_name,
    std::string namespace_name,
    std::string api_server,
    std::string bearer_token,
    std::string ca_certificate_path,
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
    throw std::invalid_argument("incomplete Kubernetes Lease adapter configuration");
  }
  if (!api_server_.starts_with("https://")) {
    throw std::invalid_argument("Kubernetes API server must use HTTPS");
  }
}

KubernetesLeaseOwnershipAdapter::~KubernetesLeaseOwnershipAdapter() = default;

bool KubernetesLeaseOwnershipAdapter::refresh() {
  const auto now = std::chrono::system_clock::now();
  const auto attempt_started = std::chrono::steady_clock::now();
  auto mark_uncertain = [this, attempt_started]() {
    permit_.report_renewal_uncertainty(attempt_started);
    permit_.evaluate_at(std::chrono::steady_clock::now());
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
  const Json &metadata = lease["metadata"];
  const Json &spec = lease["spec"];
  if (!metadata.is_object() || !spec.is_object() || !metadata["resourceVersion"].is_string()) {
    return mark_uncertain();
  }
  const std::string resource_version = metadata["resourceVersion"].get<std::string>();
  const auto observation = detail::inspect_kubernetes_lease_spec(spec, now);
  if (!observation.has_value()) {
    return mark_uncertain();
  }
  if (!detail::apply_lease_observation_for_patch(
          permit_, expected_identity_, *observation,
          std::chrono::steady_clock::now())) {
    return false;
  }

  const std::string &holder = observation->holder_identity;
  const int duration_seconds = observation->duration_seconds;

  Json patch = {{"metadata", Json::object()}};
  patch["metadata"]["resourceVersion"] = resource_version;
  patch["spec"] = {
      {"holderIdentity", expected_identity_.holder_identity},
      {"leaseDurationSeconds", duration_seconds},
      {"renewTime", format_timestamp(now)}};
  if (holder != expected_identity_.holder_identity) {
    patch["spec"]["acquireTime"] = format_timestamp(now);
    patch["spec"]["leaseTransitions"] = spec.value("leaseTransitions", 0) + 1;
  }

  const std::string patch_body = patch.dump();
  if (patch_body.size() > static_cast<std::size_t>(LONG_MAX)) {
    return mark_uncertain();
  }
  {
    CurlRequest request(implementation_->curl.get());
    request.add_header("Authorization: Bearer " + bearer_token_);
    request.add_header("Accept: application/json");
    request.add_header("Content-Type: application/merge-patch+json");
    if (request.configure(url, ca_certificate_path_, request_timeout_,
                          &patch_body) != CurlRequestResult::kSuccess ||
        request.perform(CurlRequestMethod::kPatch) !=
            CurlRequestResult::kSuccess) {
      return mark_uncertain();
    }
  }

  return permit_.confirm_renewal(expected_identity_,
                                 std::chrono::steady_clock::now());
}

} // namespace simplematch::matching
