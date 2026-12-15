#include <spdlog/common.h>
#include <spdlog/spdlog.h>

#include <array>
#include <atomic>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <ios>
#include <memory>
#include <nlohmann/json.hpp>
#include <optional>
#include <span>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#include <sys/random.h>
#include <unistd.h>

#include "simplematch/matching/config/market_reference_artifact.hpp"
#include "simplematch/matching/config/matching_topology_profile.hpp"
#include "simplematch/matching/core/deterministic_matching_core.hpp"
#include "simplematch/matching/runtime/kubernetes_lease_ownership_adapter.hpp"
#include "simplematch/matching/runtime/matching_partition_runtime_driver.hpp"
#include "simplematch/matching/runtime/matching_runtime_observation.hpp"
#include "simplematch/matching/runtime/matching_runtime_supervisor.hpp"
#include "simplematch/matching/runtime/matching_runtime_telemetry_metrics.hpp"
#include "simplematch/matching/runtime/matching_runtime_trace.hpp"
#include "simplematch/matching/runtime/partition_ownership_permit.hpp"
#include "simplematch/matching/runtime/partition_replay_coordinator.hpp"
#include "simplematch/matching/runtime/rdkafka_runtime_adapter.hpp"
#include "matching_startup.hpp"

namespace simplematch::matching {
namespace {

using Json = nlohmann::json;
using namespace std::chrono_literals;

constexpr std::string_view kDefaultStatusPath = "/var/lib/simplematch/matching/runtime-status";
constexpr std::string_view kDefaultMetricsPath = "/var/lib/simplematch/matching/runtime-metrics.json";
constexpr std::int64_t kDefaultPollTimeoutMillis = 100;
constexpr std::int64_t kDefaultFlushTimeoutMillis = 5000;
constexpr std::int64_t kDefaultLeaseRequestTimeoutMillis = 1000;
constexpr std::int64_t kRequiredLeaseFenceSeconds = 5;
constexpr std::int64_t kDefaultLeaseRenewIntervalSeconds = 2;
constexpr int kLeasePartitionIdWidth = 2;
constexpr int kErrorExitCode = 2;
constexpr int kStartupNotReadyExitCode = 3;
constexpr int kRuntimeFailureExitCode = 4;
static_assert(std::atomic<bool>::is_always_lock_free,
              "Matching signal handler requires lock-free atomic operations");
std::atomic<bool> shutdown_requested{};

void request_shutdown(int /*unused*/) noexcept {
  shutdown_requested.store(true, std::memory_order_relaxed);
}

struct RuntimeConfiguration {
  MatchingTopologyProfile profile{};
  std::string brokers;
  std::string consumer_group;
  std::string commands_topic;
  std::string events_topic;
  std::string artifact_path;
  std::string checksum_path;
  std::string trading_day;
  std::string trading_session_id;
  std::string matching_image_digest;
  std::string baseline_path;
  std::string status_path;
  std::string metrics_path;
  std::int32_t partition_id{};
  std::size_t input_capacity{};
  std::size_t output_capacity{};
  std::size_t maximum_resting_orders{};
  std::size_t maximum_distinct_commands{};
  std::size_t maximum_pending_publications{};
  std::chrono::milliseconds poll_timeout{};
  std::chrono::milliseconds flush_timeout{};
  std::chrono::milliseconds lease_request_timeout{};
  std::chrono::seconds lease_uncertainty_deadline{};
  std::chrono::seconds lease_renew_interval{};
  std::string lease_mode;
  bool static_ownership_confirmed{};
  std::string environment;
};

std::optional<std::string> captured_environment(std::string_view name) {
  const std::string key(name);
  const char *value = std::getenv(key.c_str());
  if (value == nullptr) {
    return std::nullopt;
  }
  return std::string(value);
}

std::string environment_value(std::string_view name, std::string fallback = {}) {
  return captured_environment(name).value_or(std::move(fallback));
}

std::string required_environment(std::string_view name) {
  const auto value = environment_value(name);
  if (value.empty()) {
    throw std::invalid_argument("required Matching environment variable is missing: " +
                                std::string(name));
  }
  return value;
}

template <typename Integer>
Integer positive_environment(std::string_view name, Integer fallback) {
  const auto text = environment_value(name);
  if (text.empty()) {
    return fallback;
  }
  Integer value{};
  const auto *begin = text.data();
  const auto* end = std::to_address(text.end());
  const auto parsed = std::from_chars(begin, end, value);
  if (parsed.ec != std::errc{} || parsed.ptr != end || value <= 0) {
    throw std::invalid_argument("Matching environment variable must be positive: " +
                                std::string(name));
  }
  return value;
}

template <typename Integer>
Integer non_negative_environment(std::string_view name, Integer fallback) {
  const auto text = environment_value(name);
  if (text.empty()) {
    return fallback;
  }
  Integer value{};
  const auto *begin = text.data();
  const auto* end = std::to_address(text.end());
  const auto parsed = std::from_chars(begin, end, value);
  if (parsed.ec != std::errc{} || parsed.ptr != end || value < 0) {
    throw std::invalid_argument("Matching environment variable must not be negative: " +
                                std::string(name));
  }
  return value;
}

bool boolean_environment(std::string_view name, bool fallback) {
  const auto value = environment_value(name);
  if (value.empty()) {
    return fallback;
  }
  if (value == "true") {
    return true;
  }
  if (value == "false") {
    return false;
  }
  throw std::invalid_argument("Matching environment variable must be true or false: " +
                              std::string(name));
}

std::string read_file(const std::string &path) {
  const std::ifstream input(path, std::ios::binary);
  if (!input) {
    throw std::runtime_error("The Matching runtime could not open file: " + path);
  }
  std::ostringstream content;
  content << input.rdbuf();
  if (!input.good() && !input.eof()) {
    throw std::runtime_error("The Matching runtime could not read the complete file: " + path);
  }
  return content.str();
}

std::string trim_text(std::string value) {
  while (!value.empty() && (value.back() == '\n' || value.back() == '\r' || value.back() == ' ' ||
                            value.back() == '\t')) {
    value.pop_back();
  }
  std::size_t first = 0;
  while (first < value.size() && (value[first] == ' ' || value[first] == '\t')) {
    ++first;
  }
  return value.substr(first);
}

std::string process_incarnation_hex() {
  std::array<unsigned char, 16> random{};
  std::size_t filled = 0;
  while (filled < random.size()) {
    const auto count = ::getrandom(random.data() + filled, random.size() - filled, 0);
    if (count < 0 && errno == EINTR) {
      continue;
    }
    if (count <= 0) {
      throw std::runtime_error("Matching cannot obtain a secure process incarnation");
    }
    filled += static_cast<std::size_t>(count);
  }
  constexpr char hex[] = "0123456789abcdef";
  std::string identity;
  identity.reserve(random.size() * 2);
  for (const auto byte : random) {
    identity.push_back(hex[byte >> 4]);
    identity.push_back(hex[byte & 0x0f]);
  }
  return identity;
}

std::string process_holder_identity(const RuntimeConfiguration& configuration) {
  std::string holder = required_environment("MATCHING_POD_NAME") + ":" +
                       required_environment("MATCHING_POD_UID");
  if (configuration.lease_mode != "kubernetes") {
    return holder;
  }
  // The StatefulSet executes this binary directly as the container's PID 1.
  // An exec'd helper or shared-process Pod cannot claim a new incarnation.
  if (::getpid() != 1) {
    throw std::runtime_error("Kubernetes Matching ownership requires container PID 1");
  }
  holder += ":" + process_incarnation_hex();
  // Kubelet copies this per-container file into lastState.terminated.message,
  // even after SIGKILL. Publish before touching the Lease or Kafka.
  std::ofstream message("/dev/termination-log", std::ios::trunc);
  if (!message) {
    throw std::runtime_error("Kubernetes process incarnation file is unavailable");
  }
  message << holder;
  message.flush();
  if (!message) {
    throw std::runtime_error("Kubernetes process incarnation cannot be published");
  }
  return holder;
}

RuntimeConfiguration load_configuration() {
  const auto profile = parse_matching_topology_profile(
      required_environment("MATCHING_TOPOLOGY_PROFILE"));
  if (!profile.has_value()) {
    throw std::invalid_argument("MATCHING_TOPOLOGY_PROFILE must name an approved topology");
  }
  const auto limits = matching_topology_limits(*profile);
  RuntimeConfiguration configuration{
      .profile = *profile,
      .brokers = required_environment("MATCHING_KAFKA_BROKERS"),
      .consumer_group = environment_value("MATCHING_CONSUMER_GROUP",
                                          "matching-partition-consumer"),
      .commands_topic =
          environment_value("MATCHING_COMMANDS_TOPIC", "matching.commands"),
      .events_topic =
          environment_value("MATCHING_EVENTS_TOPIC", "matching.events"),
      .artifact_path = required_environment("MATCHING_ARTIFACT_PATH"),
      .checksum_path = environment_value(
          "MATCHING_ARTIFACT_CHECKSUM_PATH",
          "/etc/simplematch/market-reference/market_reference.sha256"),
      .trading_day = required_environment("MATCHING_TRADING_DAY"),
      .trading_session_id = required_environment("MATCHING_TRADING_SESSION_ID"),
      .matching_image_digest =
          required_environment("MATCHING_MATCHING_IMAGE_DIGEST"),
      .baseline_path = environment_value(
          "MATCHING_BASELINE_PATH",
          "/var/lib/simplematch/matching/partition-baseline.json"),
      .status_path = environment_value("MATCHING_STATUS_PATH",
                                       std::string(kDefaultStatusPath)),
      .metrics_path = environment_value("MATCHING_METRICS_PATH",
                                        std::string(kDefaultMetricsPath)),
      .partition_id =
          non_negative_environment<std::int32_t>("MATCHING_PARTITION_ID", -1),
      .input_capacity = positive_environment<std::size_t>(
          "MATCHING_INPUT_CAPACITY", limits.input_capacity),
      .output_capacity = positive_environment<std::size_t>(
          "MATCHING_OUTPUT_CAPACITY", limits.output_capacity),
      .maximum_resting_orders = positive_environment<std::size_t>(
          "MATCHING_MAX_RESTING_ORDERS_PER_INSTRUMENT",
          limits.maximum_resting_orders_per_side),
      .maximum_distinct_commands = positive_environment<std::size_t>(
          "MATCHING_MAX_DISTINCT_COMMANDS", limits.maximum_distinct_commands),
      .maximum_pending_publications = positive_environment<std::size_t>(
          "MATCHING_MAX_PENDING_PUBLICATIONS", limits.maximum_pending_publications),
      .poll_timeout =
          std::chrono::milliseconds(positive_environment<std::int64_t>(
              "MATCHING_POLL_TIMEOUT_MILLIS", kDefaultPollTimeoutMillis)),
      .flush_timeout =
          std::chrono::milliseconds(positive_environment<std::int64_t>(
              "MATCHING_FLUSH_TIMEOUT_MILLIS", kDefaultFlushTimeoutMillis)),
      .lease_request_timeout =
          std::chrono::milliseconds(positive_environment<std::int64_t>(
              "MATCHING_LEASE_REQUEST_TIMEOUT_MILLIS",
              kDefaultLeaseRequestTimeoutMillis)),
      .lease_uncertainty_deadline =
          std::chrono::seconds(positive_environment<std::int64_t>(
              "MATCHING_LEASE_UNCERTAINTY_FENCE_SECONDS",
              kRequiredLeaseFenceSeconds)),
      .lease_renew_interval =
          std::chrono::seconds(positive_environment<std::int64_t>(
              "MATCHING_LEASE_RENEW_INTERVAL_SECONDS", kDefaultLeaseRenewIntervalSeconds)),
      .lease_mode = environment_value("MATCHING_LEASE_MODE", "kubernetes"),
      .static_ownership_confirmed =
          boolean_environment("MATCHING_STATIC_OWNERSHIP_CONFIRMED", false),
      .environment = environment_value("MATCHING_ENVIRONMENT")};
  if (!valid_matching_partition(configuration.profile, configuration.partition_id)) {
    throw std::invalid_argument("MATCHING_PARTITION_ID is outside the selected topology");
  }
  if (configuration.profile == MatchingTopologyProfile::kLocalFiveFourHundred &&
      (configuration.environment != "local" ||
       configuration.input_capacity != limits.input_capacity ||
       configuration.output_capacity != limits.output_capacity ||
       configuration.maximum_resting_orders != limits.maximum_resting_orders_per_side ||
       configuration.maximum_distinct_commands != limits.maximum_distinct_commands ||
       configuration.maximum_pending_publications != limits.maximum_pending_publications)) {
    throw std::invalid_argument("Local Matching requires its approved environment and capacities");
  }
  if (configuration.trading_session_id !=
      configuration.trading_day + "-regular") {
    throw std::invalid_argument(
        "trading_session_id must equal trading_day + '-regular'");
  }
  if (configuration.lease_mode == "kubernetes" &&
      (configuration.lease_uncertainty_deadline !=
           std::chrono::seconds(kRequiredLeaseFenceSeconds) ||
       configuration.lease_renew_interval >=
           configuration.lease_uncertainty_deadline)) {
    throw std::invalid_argument(
        "Matching Lease requires a five-second deadline and faster renewal");
  }
  return configuration;
}

auto stage_atomic_file(const std::string &path, std::string_view content) {
  const std::filesystem::path destination(path);
  if (!destination.parent_path().empty()) {
    std::filesystem::create_directories(destination.parent_path());
  }
  const std::filesystem::path temporary = destination.string() + ".next";
  std::ofstream output(temporary, std::ios::trunc);
  if (!output) {
    throw std::runtime_error("The Matching runtime could not open its output file");
  }
  output << content;
  if (!content.empty() && content.back() != '\n') {
    output << '\n';
  }
  output.flush();
  if (!output) {
    throw std::runtime_error("The Matching runtime could not flush its output file");
  }
  output.close();
  if (!output) {
    throw std::runtime_error("The Matching runtime could not close its output file");
  }
  return [temporary, destination] { std::filesystem::rename(temporary, destination); };
}

void write_atomic_file(const std::string &path, std::string_view content) {
  stage_atomic_file(path, content)();
}

void write_status(const std::string &path, std::string_view status) {
  write_atomic_file(path, status);
}

std::int64_t current_epoch_millis() {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

void write_runtime_state_metrics(const std::string &path, std::string_view runtime_state) {
  const Json encoded = {
      {"schema_version", 1},
      {"updated_at_epoch_ms", current_epoch_millis()},
      {"runtime_state", runtime_state},
  };
  write_atomic_file(path, encoded.dump());
}

struct ObservationSource {
  const PartitionOwnershipIdentity& ownership;
  const std::string& artifact_id;
  const PinnedMatchingIdentity& identity;
  const PartitionReplayCoordinator& coordinator;
};

/** The coordinator is sampled only by its owning thread, never by the writer. */
class RuntimeObservationOutput {
 public:
  RuntimeObservationOutput(const RuntimeConfiguration& configuration, ObservationSource source,
                           MatchingRuntimeTrace& trace, MatchingRuntimeTelemetryMetrics& metrics)
      : source_(source),
        trace_(trace),
        metrics_(metrics),
        status_path_(configuration.status_path),
        publisher_([path = configuration.metrics_path](const MatchingRuntimeObservation& observation) {
          return stage_atomic_file(path, encode_matching_runtime_observation(observation));
        }) {}

  void check_failure() { publisher_.check_failure(); }

  void invalidate() {
    metrics_.publish_unready();
    publisher_.invalidate();
  }

  int run_owner(const std::function<int()>& run, const std::function<void()>& revoke) {
    return publisher_.run_owner(run, [&] {
      revoke();
      metrics_.publish_unready();
    });
  }

  void boundary(std::string_view state) {
    publisher_.invalidate();
    const auto sampled_at = current_epoch_millis();
    offer(state, source_.coordinator.status(), sampled_at);
    publisher_.flush();
  }

  void observe(const PartitionOwnershipPermit& permit) {
    const auto sampled_at = current_epoch_millis();
    auto replay = source_.coordinator.status();
    const bool can_serve = replay.state == PartitionSessionState::kOpen &&
                           permit.allows_processing();
    const bool confirmed = can_serve &&
                           replay.ownership.state == PartitionOwnershipState::kPermitted;
    const bool boundary = can_serve != runtime_ready_ || (safety_ready_ && !confirmed);
    if (boundary) {
      publisher_.invalidate();
    }
    if (runtime_ready_ && !can_serve) {
      write_status(status_path_, "RUNNING");
    }
    if (boundary || std::chrono::steady_clock::now() >= next_snapshot_) {
      offer(can_serve ? "READY" : "RUNNING", std::move(replay), sampled_at);
      next_snapshot_ = std::chrono::steady_clock::now() + 1s;
    }
    if (boundary) {
      publisher_.flush();
    }
    if (!runtime_ready_ && can_serve) {
      write_status(status_path_, "READY");
      trace_.ready();
    }
    runtime_ready_ = can_serve;
    safety_ready_ = confirmed;
  }

 private:
  void offer(std::string_view state, PartitionReplayStatus replay, std::int64_t sampled_at) {
    MatchingRuntimeObservation observation{
        .partition_id = source_.ownership.partition_id,
        .owner_id = source_.ownership.holder_identity,
        .artifact_id = source_.artifact_id,
        .identity = source_.identity,
        .metrics = source_.coordinator.runtime().metrics(),
        .replay = std::move(replay),
        .runtime_state = std::string(state),
        .updated_at_epoch_ms = sampled_at};
    metrics_.publish(observation);
    publisher_.offer(std::move(observation));
  }

  ObservationSource source_;
  MatchingRuntimeTrace& trace_;
  MatchingRuntimeTelemetryMetrics& metrics_;
  std::string status_path_;
  bool runtime_ready_{};
  bool safety_ready_{};
  std::chrono::steady_clock::time_point next_snapshot_{std::chrono::steady_clock::now()};
  MatchingRuntimeObservationPublisher publisher_;
};

bool status_is(const std::string &path, std::string_view expected) {
  try {
    std::ifstream input(path);
    std::string actual;
    std::getline(input, actual);
    return actual == expected;
  } catch (const std::ios_base::failure &) {
    return false;
  }
}

int run_probe(std::string_view mode) {
  const auto path = environment_value("MATCHING_STATUS_PATH", std::string(kDefaultStatusPath));
  if (mode == "readiness") {
    return status_is(path, "READY") ? 0 : 1;
  }
  if (mode == "liveness") {
    if (!status_is(path, "RUNNING") && !status_is(path, "READY")) {
      return 1;
    }
    const auto heartbeat_path =
        environment_value("MATCHING_METRICS_PATH", std::string(kDefaultMetricsPath));
    try {
      const auto observation = Json::parse(read_file(heartbeat_path));
      const auto& timestamp = observation.at("updated_at_epoch_ms");
      if (!timestamp.is_number_integer()) {
        return 1;
      }
      const auto sampled_at = timestamp.get<std::int64_t>();
      const auto now = current_epoch_millis();
      return sampled_at > 0 && sampled_at <= now &&
                     std::chrono::milliseconds(now - sampled_at) <= 30s
                 ? 0 : 1;
    } catch (const std::exception &) {
      return 1;
    }
  }
  throw std::invalid_argument("Matching command must be readiness or liveness");
}

std::vector<CoreInstrument> assigned_instruments(
    const std::string &artifact_json, std::int32_t partition_id) {
  const Json artifact = Json::parse(artifact_json);
  const Json &assignments = artifact.at("routingPolicy").at("assignments");
  std::vector<CoreInstrument> instruments;
  for (const auto &assignment : assignments) {
    if (assignment.at("partitionId").get<std::int32_t>() != partition_id) {
      continue;
    }
    const auto instrument = CoreInstrument::create(
        assignment.at("venueMic").get<std::string>(), assignment.at("symbol").get<std::string>());
    if (!instrument.has_value()) {
      throw std::runtime_error("artifact contains an invalid Matching instrument");
    }
    instruments.push_back(*instrument);
  }
  if (instruments.empty()) {
    throw std::runtime_error("Matching partition has no assigned instruments");
  }
  return instruments;
}

std::string artifact_routing_version(const std::string &artifact_json) {
  return Json::parse(artifact_json).at("metadata").at("routingAlgorithmVersion").get<std::string>();
}

struct LeaseConnectionConfiguration {
  std::string host;
  std::string port;
  std::string namespace_path;
  std::string token_path;
  std::string ca_path;
  std::string lease_prefix;
};

LeaseConnectionConfiguration load_lease_configuration(
    const RuntimeConfiguration& configuration,
    const std::optional<std::string>& host) {
  if (configuration.lease_mode != "kubernetes") {
    throw std::invalid_argument(
        "Kubernetes Lease adapter requires MATCHING_LEASE_MODE=kubernetes");
  }
  if (!host.has_value() || host->empty()) {
    throw std::invalid_argument(
        "required Matching environment variable is missing: KUBERNETES_SERVICE_HOST");
  }
  return {.host = *host,
          .port = environment_value("KUBERNETES_SERVICE_PORT_HTTPS", "443"),
          .namespace_path = environment_value("MATCHING_NAMESPACE_PATH", "/var/run/secrets/kubernetes.io/serviceaccount/namespace"),
          .token_path = environment_value("MATCHING_TOKEN_PATH", "/var/run/secrets/kubernetes.io/serviceaccount/token"),
          .ca_path = environment_value("MATCHING_CA_CERTIFICATE_PATH", "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"),
          .lease_prefix = environment_value("MATCHING_LEASE_NAME_PREFIX", "matching-partition-")};
}

std::unique_ptr<KubernetesLeaseOwnershipAdapter> create_lease_adapter(
    const RuntimeConfiguration& configuration,
    const LeaseConnectionConfiguration& connection,
    LeaseFencedPartitionOwnershipPermit& permit,
    const PartitionOwnershipIdentity& identity) {
  const auto namespace_name = trim_text(read_file(connection.namespace_path));
  const auto token = trim_text(read_file(connection.token_path));
  std::ostringstream lease_name;
  lease_name << connection.lease_prefix << std::setfill('0') << std::setw(kLeasePartitionIdWidth) << configuration.partition_id;
  return std::make_unique<KubernetesLeaseOwnershipAdapter>(
      permit, identity, lease_name.str(), namespace_name,
      "https://" + connection.host + ":" + connection.port, token, connection.ca_path,
      configuration.lease_request_timeout);
}

void log_failure(const char* summary, const std::exception& failure) noexcept {
  try {
    spdlog::error("{}: {}", summary, failure.what());
  } catch (...) {
    // No exception from the logger may replace the primary runtime failure.
    if (std::fputs(summary, stderr) == EOF ||
        std::fputs(": ", stderr) == EOF ||
        std::fputs(failure.what(), stderr) == EOF) {
      return;
    }
    if (std::fputc('\n', stderr) == EOF) {
      return;
    }
  }
}

template <typename Write>
void report_failure(const char* summary, const Write& write) noexcept {
  try {
    write();
  } catch (const std::exception& failure) {
    log_failure(summary, failure);
  } catch (...) {
    // The reporting operation cannot throw past this best-effort boundary.
    if (std::fputs(summary, stderr) != EOF &&
        std::fputs(": unknown failure\n", stderr) == EOF) {
      return;
    }
  }
}

struct RuntimeOwnership {
  std::shared_ptr<PartitionOwnershipPermit> permit;
  std::unique_ptr<KubernetesLeaseOwnershipAdapter> lease_adapter;
};

RuntimeOwnership create_runtime_ownership(
    const RuntimeConfiguration& configuration,
    const PartitionOwnershipIdentity& identity) {
  const auto kubernetes_host = captured_environment("KUBERNETES_SERVICE_HOST");
  if (configuration.lease_mode == "static") {
    // A boolean is not fencing evidence. Never silently bypass Lease in a
    // Kubernetes Pod or in an explicitly production-labelled process.
    if (!configuration.static_ownership_confirmed ||
        kubernetes_host.has_value() ||
        configuration.environment == "production") {
      throw std::invalid_argument(
          "static ownership requires non-production externally certified "
          "exclusivity");
    }
    return {.permit = std::make_shared<StaticPartitionOwnershipPermit>(identity),
            .lease_adapter = nullptr};
  }
  const auto connection = load_lease_configuration(configuration, kubernetes_host);
  auto permit = std::make_shared<LeaseFencedPartitionOwnershipPermit>(
      identity, configuration.lease_uncertainty_deadline);
  auto adapter = create_lease_adapter(configuration, connection, *permit, identity);
  return {.permit = std::move(permit), .lease_adapter = std::move(adapter)};
}

std::optional<int> await_partition_ownership(
    const RuntimeConfiguration& configuration,
    const RuntimeOwnership& ownership,
    MatchingRuntimeTelemetryMetrics& metrics) {
  if (ownership.lease_adapter == nullptr) {
    return std::nullopt;
  }
  // Keep polling until Kubelet's predecessor evidence becomes observable.
  // An inconclusive Pod status never authorizes a time-based takeover.
  while (!ownership.lease_adapter->refresh()) {
    if (ownership.permit->status().state == PartitionOwnershipState::kSelfFenced) {
      report_failure("Matching NOT_READY metrics reporting failed", [&] {
        write_runtime_state_metrics(configuration.metrics_path, "NOT_READY");
      });
      report_failure("Matching NOT_READY status reporting failed", [&] {
        write_status(configuration.status_path, "NOT_READY");
      });
      metrics.publish_unready();
      return kStartupNotReadyExitCode;
    }
    write_runtime_state_metrics(configuration.metrics_path, "NOT_READY");
    write_status(configuration.status_path, "NOT_READY");
    metrics.publish_unready();
    if (shutdown_requested.load(std::memory_order_relaxed)) {
      write_status(configuration.status_path, "STOPPED");
      return 0;
    }
    std::this_thread::sleep_for(configuration.lease_renew_interval);
  }
  return std::nullopt;
}

void save_changed_baseline(
    const PvcBaselineMetadataStore& store,
    const std::optional<PartitionBaselineMetadata>& baseline,
    std::optional<PartitionBaselineMetadata>& last_saved_baseline) {
  if (baseline.has_value() && baseline != last_saved_baseline) {
    store.save(*baseline);
    last_saved_baseline = baseline;
  }
}

int run_live_partition(
    const RuntimeConfiguration& configuration,
    MatchingPartitionRuntimeDriver& driver,
    const PartitionReplayCoordinator& coordinator,
    const PartitionOwnershipPermit& permit,
    RdkafkaDirectPartitionKafkaConsumer& consumer,
    RdkafkaAtomicCommandPublisher& publisher,
    KubernetesLeaseOwnershipAdapter* lease_adapter,
    const PvcBaselineMetadataStore& baseline_store,
    RuntimeObservationOutput& observations) {
  const auto report_terminal_state = [&](std::string_view state) {
    publisher.revoke_runtime_permission();
    observations.invalidate();
    write_status(configuration.status_path, state);
    observations.boundary(state);
  };
  if (!driver.start(&baseline_store)) {
    report_terminal_state("NOT_READY");
    return kStartupNotReadyExitCode;
  }
  std::optional<PartitionBaselineMetadata> last_saved_baseline;
  observations.boundary("RUNNING");
  write_status(configuration.status_path, "RUNNING");
  for (;;) {
    observations.check_failure();
    if (shutdown_requested.load(std::memory_order_relaxed)) {
      // Stop advertising readiness while the old Owner is still draining.
      observations.invalidate();
      write_status(configuration.status_path, "RUNNING");
      observations.boundary("RUNNING");
      const bool stopped = lease_adapter == nullptr
                               ? driver.shutdown(configuration.flush_timeout)
                               : driver.shutdown_for_handover(configuration.flush_timeout);
      if (const auto baseline = coordinator.baseline_metadata(); stopped) {
        save_changed_baseline(baseline_store, baseline, last_saved_baseline);
      }
      if (!stopped) {
        report_terminal_state("FAILED");
        return kRuntimeFailureExitCode;
      }
      if (lease_adapter != nullptr &&
          (!publisher.finish_for_handover() || !consumer.finish_for_handover() ||
           !lease_adapter->release_after_handover())) {
        // A failed or uncertain broker result cannot authorize Lease release.
        // Both clients must be closed before B may acquire the unheld Lease.
        report_terminal_state("FAILED");
        return kRuntimeFailureExitCode;
      }
      observations.boundary("STOPPED");
      write_status(configuration.status_path, "STOPPED");
      return 0;
    }
    const auto step = driver.run_once();
    if (step == MatchingPartitionDriverStep::kFailedClosed ||
        step == MatchingPartitionDriverStep::kOwnershipDenied) {
      report_terminal_state("FAILED");
      return kRuntimeFailureExitCode;
    }
    save_changed_baseline(baseline_store, coordinator.baseline_metadata(),
                          last_saved_baseline);
    observations.observe(permit);
  }
}

int run_runtime() {
  const RuntimeConfiguration configuration = load_configuration();
  shutdown_requested.store(false, std::memory_order_relaxed);
  // Publish authoritative terminal state before draining optional diagnostics,
  // including when driver or ownership initialization throws.
  std::optional<MatchingRuntimeTrace> runtime_trace;
  std::optional<MatchingRuntimeTelemetryMetrics> runtime_metrics;
  try {
    startup::install_shutdown_signals(std::signal, request_shutdown);
    write_runtime_state_metrics(configuration.metrics_path, "STARTING");
    write_status(configuration.status_path, "STARTING");
    const std::string artifact_json = read_file(configuration.artifact_path);
    const std::string checksum = read_file(configuration.checksum_path);
    const auto decision = MarketReferenceArtifactLoader::load(
        artifact_json, checksum, configuration.trading_day, configuration.profile);
    if (decision.action != MarketReferenceArtifactAction::kProceed) {
      throw std::runtime_error("Matching artifact rejected: " + decision.reason);
    }

    const std::string artifact_identity =
        configuration.trading_day + ":" + trim_text(checksum);
    const std::string artifact_id = "market-reference-" + configuration.trading_day;
    runtime_trace.emplace(configuration.partition_id,
                          environment_value("MATCHING_OTLP_TRACE_ENDPOINT"));
    runtime_metrics.emplace(configuration.partition_id,
                            environment_value("MATCHING_OTLP_METRICS_ENDPOINT"));
    runtime_metrics->publish_unready();
    const PartitionOwnershipIdentity ownership_identity{
        .partition_id = configuration.partition_id,
        .holder_identity = process_holder_identity(configuration),
        .trading_session_id = configuration.trading_session_id};
    const auto ownership = create_runtime_ownership(configuration, ownership_identity);
    if (const auto terminal_exit =
            await_partition_ownership(configuration, ownership, *runtime_metrics)) {
      return *terminal_exit;
    }

    const PinnedMatchingIdentity pinned_identity{
        .artifact_identity = artifact_identity,
        .trading_session_id = configuration.trading_session_id,
        .routing_algorithm_version = artifact_routing_version(artifact_json),
        .matching_image_digest = configuration.matching_image_digest,
        .command_schema_version = 1,
        .event_schema_version = 1,
        .event_identity_version = 1};
    auto core = std::make_unique<DeterministicMatchingCore>(
        assigned_instruments(artifact_json, configuration.partition_id),
        configuration.maximum_resting_orders,
        configuration.partition_id, configuration.profile);
    const DirectKafkaPartitionAssignment assignment{
        .topic = configuration.commands_topic,
        .partition = configuration.partition_id,
        .profile = configuration.profile};
    RdkafkaDirectPartitionKafkaConsumer consumer(
        configuration.brokers,
        configuration.consumer_group + "-" + std::to_string(configuration.partition_id),
        configuration.poll_timeout);
    RdkafkaAtomicCommandPublisher publisher(
        configuration.brokers, configuration.events_topic, consumer,
        ownership.permit);
    PartitionReplayCoordinator coordinator(
        assignment,
        pinned_identity,
        ownership.permit,
        std::move(core),
        configuration.input_capacity,
        configuration.output_capacity,
        configuration.maximum_distinct_commands,
        configuration.maximum_pending_publications);
    const PvcBaselineMetadataStore baseline_store(configuration.baseline_path);
    RuntimeSupervisorOptions supervisor_options;
    supervisor_options.ownership_poll_interval =
        configuration.lease_renew_interval;
    if (ownership.lease_adapter != nullptr) {
      supervisor_options.ownership_observer = [&ownership] {
        return ownership.lease_adapter->refresh();
      };
    }
    // Unwind the business driver before joining the diagnostic writer on failure.
    RuntimeObservationOutput observations(
        configuration,
        {.ownership = ownership_identity, .artifact_id = artifact_id,
         .identity = pinned_identity, .coordinator = coordinator}, *runtime_trace,
        *runtime_metrics);
    MatchingPartitionRuntimeDriver driver(
        consumer,
        coordinator,
        publisher,
        std::make_unique<NativeCpuAffinity>(),
        std::move(supervisor_options));
    return observations.run_owner([&] {
      runtime_trace->start_recovery();
      return run_live_partition(configuration, driver, coordinator, *ownership.permit,
                                consumer, publisher, ownership.lease_adapter.get(),
                                baseline_store, observations);
    }, [&] { publisher.revoke_runtime_permission(); });
  } catch (const std::exception &failure) {
    report_failure("Matching FAILED metrics reporting failed", [&] {
      write_runtime_state_metrics(configuration.metrics_path, "FAILED");
    });
    report_failure("Matching FAILED status reporting failed", [&] {
      write_status(configuration.status_path, "FAILED");
    });
    if (runtime_metrics) {
      runtime_metrics->publish_unready();
    }
    log_failure("Matching runtime terminated", failure);
    return kErrorExitCode;
  }
}

} // namespace
} // namespace simplematch::matching

int main(int argc, char **argv) {
  constexpr int kProbeArgumentCount = 2;
  try {
    const std::span<char*> arguments(argv, static_cast<std::size_t>(argc));
    spdlog::set_pattern("%Y-%m-%dT%H:%M:%S.%e [%l] %v");
    spdlog::flush_on(spdlog::level::err);
    if (argc == kProbeArgumentCount && (std::string_view(arguments[1]) == "readiness" ||
                      std::string_view(arguments[1]) == "liveness")) {
      return simplematch::matching::run_probe(arguments[1]);
    }
    if (argc == 1) {
      return simplematch::matching::run_runtime();
    }
    throw std::invalid_argument("usage: simplematch-matching [readiness|liveness]");
  } catch (const std::exception &failure) {
    simplematch::matching::log_failure("Matching command-line invocation failed", failure);
    return simplematch::matching::kErrorExitCode;
  }
}
