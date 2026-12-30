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
#include <ctime>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <filesystem>
#include <fstream>
#include <ios>
#include <limits>
#include <memory>
#include <nlohmann/json.hpp>
#include <optional>
#include <span>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#include <sys/random.h>

#include "simplematch/matching/config/market_reference_artifact.hpp"
#include "simplematch/matching/config/matching_topology_profile.hpp"
#include "simplematch/matching/core/deterministic_matching_core.hpp"
#include "simplematch/matching/runtime/matching_partition_runtime_driver.hpp"
#include "simplematch/matching/runtime/matching_runtime_observation.hpp"
#include "simplematch/matching/runtime/matching_runtime_supervisor.hpp"
#include "simplematch/matching/runtime/matching_runtime_telemetry_metrics.hpp"
#include "simplematch/matching/runtime/matching_runtime_trace.hpp"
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
constexpr auto kShutdownTimeout = 5000ms;
constexpr std::size_t kDefaultInputCapacity = 1024;
constexpr std::size_t kDefaultRestingOrders = 1024;
constexpr std::size_t kLocalDistinctCommands = 1'000'000;
constexpr std::size_t kExternalDistinctCommands = 10'000'000;
constexpr int kErrorExitCode = 2;
constexpr int kStartupNotReadyExitCode = 3;
constexpr int kRuntimeFailureExitCode = 4;
static_assert(std::atomic<bool>::is_always_lock_free,
              "Matching signal handler requires lock-free atomic operations");
// The signal handler and owner loop share process-lifetime lock-free state.
// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
std::atomic<bool> shutdown_requested{};

void request_shutdown(int /*unused*/) noexcept {
  shutdown_requested.store(true, std::memory_order_relaxed);
}

struct RuntimeConfiguration {
  MatchingTopologyProfile profile{};
  std::string brokers;
  std::string commands_topic;
  std::string events_topic;
  std::string artifact_path;
  std::string trading_day;
  std::string trading_session_id;
  std::string matching_image_digest;
  std::string status_path;
  std::string metrics_path;
  std::int32_t partition_id{};
  std::size_t input_capacity{};
  std::size_t maximum_resting_orders{};
  std::size_t maximum_distinct_commands{};
  std::chrono::milliseconds poll_timeout{};
  std::string environment;
  bool enforce_monotonic_execution_time{};
};

std::optional<std::string> captured_environment(std::string_view name) {
  const std::string key(name);
  // Process environment is read-only; copy the value before returning.
  // NOLINTNEXTLINE(concurrency-mt-unsafe)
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
  const auto text = environment_value(name);
  if (text.empty()) {
    return fallback;
  }
  if (text == "true") {
    return true;
  }
  if (text == "false") {
    return false;
  }
  throw std::invalid_argument("Matching boolean environment variable must be true or false: " +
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

std::string process_incarnation_hex() {
  constexpr std::size_t kIncarnationBytes = 16;
  constexpr std::size_t kHexDigitsPerByte = 2;
  constexpr int kHexNibbleBits = 4;
  constexpr unsigned char kHexLowNibbleMask = 0x0f;
  std::array<unsigned char, kIncarnationBytes> random{};
  std::size_t filled = 0;
  while (filled < random.size()) {
    const auto remaining = std::span(random).subspan(filled);
    const auto count = ::getrandom(remaining.data(), remaining.size(), 0);
    if (count < 0 && errno == EINTR) {
      continue;
    }
    if (count <= 0) {
      throw std::runtime_error("Matching cannot obtain a secure process incarnation");
    }
    filled += static_cast<std::size_t>(count);
  }
  constexpr std::string_view hex = "0123456789abcdef";
  std::string identity;
  identity.reserve(random.size() * kHexDigitsPerByte);
  for (const auto byte : random) {
    identity.push_back(hex.at(byte >> kHexNibbleBits));
    identity.push_back(hex.at(byte & kHexLowNibbleMask));
  }
  return identity;
}

std::string process_owner_id() {
  return required_environment("MATCHING_POD_NAME") + ":" +
         required_environment("MATCHING_POD_UID") + ":" + process_incarnation_hex();
}

RuntimeConfiguration load_configuration() {
  const auto profile = parse_matching_topology_profile(
      required_environment("MATCHING_TOPOLOGY_PROFILE"));
  if (!profile.has_value()) {
    throw std::invalid_argument("MATCHING_TOPOLOGY_PROFILE must name an approved topology");
  }
  RuntimeConfiguration configuration{
      .profile = *profile,
      .brokers = required_environment("MATCHING_KAFKA_BROKERS"),
      .commands_topic =
          environment_value("MATCHING_COMMANDS_TOPIC", "matching.commands"),
      .events_topic =
          environment_value("MATCHING_EVENTS_TOPIC", "matching.events"),
      .artifact_path = required_environment("MATCHING_ARTIFACT_PATH"),
      .trading_day = required_environment("MATCHING_TRADING_DAY"),
      .trading_session_id = required_environment("MATCHING_TRADING_SESSION_ID"),
      .matching_image_digest =
          required_environment("MATCHING_MATCHING_IMAGE_DIGEST"),
      .status_path = environment_value("MATCHING_STATUS_PATH",
                                       std::string(kDefaultStatusPath)),
      .metrics_path = environment_value("MATCHING_METRICS_PATH",
                                        std::string(kDefaultMetricsPath)),
      .partition_id =
          non_negative_environment<std::int32_t>("MATCHING_PARTITION_ID", -1),
      .input_capacity = positive_environment<std::size_t>(
          "MATCHING_INPUT_CAPACITY", kDefaultInputCapacity),
      .maximum_resting_orders = positive_environment<std::size_t>(
          "MATCHING_MAX_RESTING_ORDERS_PER_INSTRUMENT", kDefaultRestingOrders),
      .maximum_distinct_commands = positive_environment<std::size_t>(
          "MATCHING_MAX_DISTINCT_COMMANDS",
          *profile == MatchingTopologyProfile::kFivePartitions
              ? kLocalDistinctCommands : kExternalDistinctCommands),
      .poll_timeout =
          std::chrono::milliseconds(positive_environment<std::int64_t>(
              "MATCHING_POLL_TIMEOUT_MILLIS", kDefaultPollTimeoutMillis)),
      .environment = environment_value("MATCHING_ENVIRONMENT"),
      .enforce_monotonic_execution_time = boolean_environment(
          "MATCHING_ENFORCE_MONOTONIC_EXECUTION_TIME", false)};
  if (configuration.commands_topic != "matching.commands" ||
      configuration.events_topic != "matching.events") {
    throw std::invalid_argument("Matching requires its canonical Kafka topics");
  }
  if (!valid_matching_partition(configuration.profile, configuration.partition_id)) {
    throw std::invalid_argument("MATCHING_PARTITION_ID is outside the selected topology");
  }
  const bool local = configuration.environment == "local";
  const bool external = configuration.environment == "staging" ||
                        configuration.environment == "production";
  if ((!local && !external) ||
      local != (configuration.profile == MatchingTopologyProfile::kFivePartitions)) {
    throw std::invalid_argument("Matching topology must agree with its environment");
  }
  if (configuration.trading_session_id !=
      configuration.trading_day + "-regular") {
    throw std::invalid_argument(
        "trading_session_id must equal trading_day + '-regular'");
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

std::int64_t current_boot_millis() {
#if defined(__linux__) && defined(CLOCK_BOOTTIME)
  constexpr auto kTimespecNanosecondsPerSecond = 1000000000L;
  constexpr auto kCheckedNanosecondsPerSecond = 1000000000LL;
  timespec value{};
  if (clock_gettime(CLOCK_BOOTTIME, &value) == 0 && value.tv_sec >= 0 &&
      value.tv_nsec >= 0 && value.tv_nsec < kTimespecNanosecondsPerSecond &&
      value.tv_sec <= (std::numeric_limits<std::int64_t>::max() - value.tv_nsec) /
                          kCheckedNanosecondsPerSecond) {
    const auto nanos = (static_cast<std::int64_t>(value.tv_sec) *
                        kCheckedNanosecondsPerSecond) +
                       static_cast<std::int64_t>(value.tv_nsec);
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::nanoseconds(nanos)).count();
  }
#endif
  throw std::runtime_error("Matching could not read boot-time clock");
}

void write_runtime_state_metrics(const std::string &path, std::string_view runtime_state) {
  const Json encoded = {
      {"schema_version", 1},
      {"updated_at_epoch_ms", current_epoch_millis()},
      {"updated_at_boottime_ms", current_boot_millis()},
      {"runtime_state", runtime_state},
  };
  write_atomic_file(path, encoded.dump());
}

struct ObservationSource {
  const std::string& owner_id;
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

  int run_owner(const std::function<int()>& run, const std::function<void()>& revoke,
                const auto& on_failure) {
    try {
      return publisher_.run_owner(run, [&] {
        revoke();
        metrics_.publish_unready();
      });
    } catch (const std::exception& failure) {
      return on_failure(failure);
    }
  }

  void boundary(std::string_view state) {
    publisher_.invalidate();
    const auto sampled_at = current_epoch_millis();
    const auto sampled_boot = current_boot_millis();
    offer(state, source_.coordinator.status(), sampled_at, sampled_boot);
    publisher_.flush();
  }

  void report_terminal(std::string_view state, const RuntimeConfiguration& configuration,
                       bool include_observation, const auto& emit_diagnostic);

  void observe() {
    if (shutdown_requested.load(std::memory_order_relaxed)) {
      return;
    }
    const auto sampled_at = current_epoch_millis();
    const auto sampled_boot = current_boot_millis();
    auto replay = source_.coordinator.status();
    const bool can_serve = replay.state == PartitionSessionState::kOpen;
    const bool boundary = can_serve != runtime_ready_;
    if (boundary) {
      publisher_.invalidate();
    }
    if (runtime_ready_ && !can_serve) {
      write_status(status_path_, "RUNNING");
    }
    if (shutdown_requested.load(std::memory_order_relaxed)) {
      return;
    }
    if (boundary || std::chrono::steady_clock::now() >= next_snapshot_) {
      offer(can_serve ? "READY" : "RUNNING", std::move(replay), sampled_at, sampled_boot);
      next_snapshot_ = std::chrono::steady_clock::now() + 1s;
    }
    if (boundary) {
      publisher_.flush();
    }
    if (shutdown_requested.load(std::memory_order_relaxed)) {
      return;
    }
    if (!runtime_ready_ && can_serve) {
      write_status(status_path_, "READY");
      trace_.ready();
    }
    runtime_ready_ = can_serve;
  }

 private:
  void offer(std::string_view state, PartitionReplayStatus replay, std::int64_t sampled_at,
             std::int64_t sampled_boot) {
    MatchingRuntimeObservation observation{
        .partition_id = source_.coordinator.assignment().partition,
        .owner_id = source_.owner_id,
        .artifact_id = source_.artifact_id,
        .identity = source_.identity,
        .metrics = source_.coordinator.runtime().metrics(),
        .replay = std::move(replay),
        .runtime_state = std::string(state),
        .updated_at_epoch_ms = sampled_at,
        .updated_at_boottime_ms = sampled_boot};
    metrics_.publish(observation);
    publisher_.offer(std::move(observation));
  }

  ObservationSource source_;
  MatchingRuntimeTrace& trace_;
  MatchingRuntimeTelemetryMetrics& metrics_;
  std::string status_path_;
  bool runtime_ready_{};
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
      const auto& timestamp = observation.at("updated_at_boottime_ms");
      if (!timestamp.is_number_integer() ||
          (timestamp.is_number_unsigned() &&
           !std::in_range<std::int64_t>(timestamp.get<std::uint64_t>()))) {
        return 1;
      }
      const auto sampled_at = timestamp.get<std::int64_t>();
      const auto now = current_boot_millis();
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
  return instruments;
}

std::string artifact_routing_version(const std::string &artifact_json) {
  return Json::parse(artifact_json).at("metadata").at("routingAlgorithmVersion").get<std::string>();
}

void log_failure(const char* summary, const std::exception& failure,
                 const MatchingPartitionRuntimeDriver* driver = nullptr) noexcept {
  try {
    if (driver != nullptr) {
      const auto reason = driver->failure_reason();
      if (!reason.empty()) {
        spdlog::error("{}: {} first_reason={}", summary, failure.what(), reason);
        return;
      }
    }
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

void RuntimeObservationOutput::report_terminal(
    std::string_view state, const RuntimeConfiguration& configuration,
    bool include_observation, const auto& emit_diagnostic) {
  invalidate();
  std::exception_ptr reporting_failure;
  std::exception_ptr metrics_failure;
  std::exception_ptr status_failure;
  if (include_observation) {
    try {
      write_status(status_path_, state);
      boundary(state);
    } catch (...) {
      reporting_failure = std::current_exception();
    }
  }
  if (!include_observation || reporting_failure) {
    // Both authoritative outputs are attempted before secondary logging.
    try {
      write_runtime_state_metrics(configuration.metrics_path, state);
    } catch (...) {
      metrics_failure = std::current_exception();
    }
    try {
      write_status(status_path_, state);
    } catch (...) {
      status_failure = std::current_exception();
    }
  }
  report_failure("Matching terminal diagnostic failed", emit_diagnostic);
  if (reporting_failure) {
    report_failure("Matching terminal observation reporting failed",
                   [&] { std::rethrow_exception(reporting_failure); });
  }
  if (metrics_failure) {
    report_failure("Matching terminal metrics fallback failed",
                   [&] { std::rethrow_exception(metrics_failure); });
  }
  if (status_failure) {
    report_failure("Matching terminal status fallback failed",
                   [&] { std::rethrow_exception(status_failure); });
  }
}

void report_runtime_exception(
    const RuntimeConfiguration& configuration,
    std::optional<MatchingRuntimeTelemetryMetrics>& runtime_metrics,
    const char* stage, const std::exception& failure) {
  std::exception_ptr metrics_failure;
  std::exception_ptr status_failure;
  try {
    write_runtime_state_metrics(configuration.metrics_path, "FAILED");
  } catch (...) {
    metrics_failure = std::current_exception();
  }
  try {
    write_status(configuration.status_path, "FAILED");
  } catch (...) {
    status_failure = std::current_exception();
  }
  if (runtime_metrics) {
    runtime_metrics->publish_unready();
  }
  log_failure(stage, failure);
  if (metrics_failure) {
    report_failure("Matching FAILED metrics reporting failed",
                   [&] { std::rethrow_exception(metrics_failure); });
  }
  if (status_failure) {
    report_failure("Matching FAILED status reporting failed",
                   [&] { std::rethrow_exception(status_failure); });
  }
}

// Keep lifecycle control, early publication revocation, observations and failure
// stage explicit rather than bundling independent dependencies for the metric.
// NOLINTNEXTLINE(readability-function-size)
int run_live_partition(
    const RuntimeConfiguration& configuration,
    MatchingPartitionRuntimeDriver& driver,
    RdkafkaAtomicCommandPublisher& publisher,
    RuntimeObservationOutput& observations,
    const char*& stage) {
  const auto report_terminal_state = [&](std::string_view state) {
    publisher.revoke_runtime_permission();
    observations.report_terminal(state, configuration, true, [&] {
      const auto detail = driver.failure_reason();
      spdlog::error("{}: partition={} state={}{}{}", stage,
                    configuration.partition_id, state,
                    detail.empty() ? "" : " reason=", detail);
    });
  };
  const bool started = driver.start(shutdown_requested);
  if (!started && (!shutdown_requested.load(std::memory_order_relaxed) ||
                   !driver.failure_reason().empty())) {
    report_terminal_state("NOT_READY");
    return kStartupNotReadyExitCode;
  }
  if (started && !shutdown_requested.load(std::memory_order_relaxed)) {
    stage = "Matching live execution";
    observations.boundary("RUNNING");
    write_status(configuration.status_path, "RUNNING");
  }
  for (;;) {
    observations.check_failure();
    if (shutdown_requested.load(std::memory_order_relaxed)) {
      stage = "Matching shutdown";
      publisher.revoke_runtime_permission();
      observations.invalidate();
      write_status(configuration.status_path, "RUNNING");
      observations.boundary("RUNNING");
      if (!driver.shutdown(kShutdownTimeout)) {
        report_terminal_state("FAILED");
        return kRuntimeFailureExitCode;
      }
      observations.boundary("STOPPED");
      write_status(configuration.status_path, "STOPPED");
      return 0;
    }
    const auto step = driver.run_once(shutdown_requested);
    if (step == MatchingPartitionDriverStep::kFailedClosed) {
      report_terminal_state("FAILED");
      return kRuntimeFailureExitCode;
    }
    if (step != MatchingPartitionDriverStep::kStopped &&
        !shutdown_requested.load(std::memory_order_relaxed)) {
      observations.observe();
    }
  }
}

std::string validated_artifact_identity(const RuntimeConfiguration& configuration,
                                        const std::string& artifact_json) {
  const auto decision = MarketReferenceArtifactLoader::load(
      artifact_json, configuration.trading_day, configuration.profile);
  if (decision.action != MarketReferenceArtifactAction::kProceed) {
    throw std::runtime_error("Matching artifact rejected: " + decision.reason);
  }
  return configuration.trading_day + ":" + decision.content_sha256;
}

int run_runtime() {
  const RuntimeConfiguration configuration = load_configuration();
  shutdown_requested.store(false, std::memory_order_relaxed);
  // Publish authoritative terminal state before draining optional diagnostics,
  // including when driver initialization throws.
  std::optional<MatchingRuntimeTrace> runtime_trace;
  std::optional<MatchingRuntimeTelemetryMetrics> runtime_metrics;
  const char* stage = "Matching startup";
  try {
    startup::install_shutdown_signals(std::signal, request_shutdown);
    write_runtime_state_metrics(configuration.metrics_path, "STARTING");
    write_status(configuration.status_path, "STARTING");
    const std::string artifact_json = read_file(configuration.artifact_path);
    const std::string artifact_identity = validated_artifact_identity(configuration, artifact_json);
    const std::string artifact_id = "market-reference-" + configuration.trading_day;
    runtime_trace.emplace(configuration.partition_id,
                          environment_value("MATCHING_OTLP_TRACE_ENDPOINT"));
    runtime_metrics.emplace(configuration.partition_id,
                            environment_value("MATCHING_OTLP_METRICS_ENDPOINT"));
    runtime_metrics->publish_unready();
    const auto owner_id = process_owner_id();

    const PinnedMatchingIdentity pinned_identity{
        .artifact_identity = artifact_identity,
        .trading_session_id = configuration.trading_session_id,
        .routing_algorithm_version = artifact_routing_version(artifact_json),
        .matching_image_digest = configuration.matching_image_digest,
        .command_schema_version = 1,
        .event_schema_version = 1};
    auto core = std::make_unique<DeterministicMatchingCore>(
        assigned_instruments(artifact_json, configuration.partition_id),
        configuration.maximum_resting_orders,
        configuration.partition_id, configuration.profile);
    RdkafkaDirectPartitionKafkaConsumer consumer(
        configuration.brokers,
        "matching-partition-consumer",
        configuration.poll_timeout);
    RdkafkaAtomicCommandPublisher publisher(
        configuration.brokers, configuration.events_topic, consumer);
    const ExecutionTimePolicy execution_time_policy =
        configuration.enforce_monotonic_execution_time
            ? ExecutionTimePolicy::kEnforceMonotonic
            : ExecutionTimePolicy::kAllowClockRegression;
    std::optional<RdkafkaCommittedEventHistoryReader> strict_event_history_reader;
    if (execution_time_policy == ExecutionTimePolicy::kEnforceMonotonic) {
      strict_event_history_reader.emplace(
          configuration.brokers,
          configuration.events_topic,
          configuration.profile,
          configuration.poll_timeout);
    }
    PartitionReplayCoordinator coordinator(
        {.topic = configuration.commands_topic,
         .partition = configuration.partition_id,
         .profile = configuration.profile},
        pinned_identity,
        std::move(core),
        configuration.input_capacity,
        configuration.maximum_distinct_commands,
        execution_time_policy);
    // Unwind the business driver before joining the diagnostic writer on failure.
    RuntimeObservationOutput observations(
        configuration,
        {.owner_id = owner_id, .artifact_id = artifact_id,
         .identity = pinned_identity, .coordinator = coordinator}, *runtime_trace,
        *runtime_metrics);
    MatchingPartitionRuntimeDriver driver(
        consumer,
        coordinator,
        publisher,
        std::make_unique<NativeCpuAffinity>(),
        {},
        strict_event_history_reader ? &*strict_event_history_reader : nullptr);
    return observations.run_owner([&] {
      runtime_trace->start_recovery();
      return run_live_partition(configuration, driver, publisher, observations, stage);
    }, [&] { publisher.revoke_runtime_permission(); }, [&](const std::exception& failure) {
      // Keep the Driver alive until its first cause has been reported.
      publisher.revoke_runtime_permission();
      // Do not sample the Coordinator on an exceptional exit.
      observations.report_terminal("FAILED", configuration, false, [&] {
        log_failure(stage, failure, &driver);
      });
      return kErrorExitCode;
    });
  } catch (const std::exception &failure) {
    report_runtime_exception(configuration, runtime_metrics, stage, failure);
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
