#include "simplematch/matching/runtime/matching_runtime_telemetry_metrics.hpp"

#include <atomic>
#include <chrono>
#include <mutex>
#include <opentelemetry/exporters/otlp/otlp_http_metric_exporter_factory.h>
#include <opentelemetry/exporters/otlp/otlp_http_metric_exporter_options.h>
#include <opentelemetry/sdk/metrics/export/periodic_exporting_metric_reader.h>
#include <opentelemetry/sdk/metrics/meter_provider.h>
#include <optional>
#include <utility>
#include <vector>

#include "simplematch/matching/runtime/matching_runtime_observation.hpp"

namespace simplematch::matching {
namespace {
namespace otlp = opentelemetry::exporter::otlp;
namespace sdk = opentelemetry::sdk;
namespace metrics = opentelemetry::metrics;
using namespace std::chrono_literals;

using Value = std::optional<std::int64_t>;

struct Sample {
  Value updated_at;
  Value ready;
  Value partition_open;
  Value ownership_permitted;
  Value input_capacity;
  Value input_occupancy;
  Value output_capacity;
  Value output_occupancy;
  Value pending_inputs;
  Value pending_publications;
  Value publication_capacity;
  Value completed_offset;
};

Value count(std::size_t value) noexcept {
  return std::in_range<std::int64_t>(value)
      ? Value{static_cast<std::int64_t>(value)} : std::nullopt;
}

Sample snapshot(const MatchingRuntimeObservation& observation) noexcept {
  return {
      .updated_at = observation.updated_at_epoch_ms,
      .ready = observation.runtime_state == "READY" ? 1 : 0,
      .partition_open = observation.replay.state == PartitionSessionState::kOpen ? 1 : 0,
      .ownership_permitted =
          observation.replay.ownership.state == PartitionOwnershipState::kPermitted ? 1 : 0,
      .input_capacity = count(observation.metrics.input_capacity),
      .input_occupancy = count(observation.metrics.input_occupancy),
      .output_capacity = count(observation.metrics.output_capacity),
      .output_occupancy = count(observation.metrics.output_occupancy),
      .pending_inputs = count(observation.replay.pending_input_count),
      .pending_publications = count(observation.replay.pending_publication_count),
      .publication_capacity = count(observation.replay.maximum_pending_publications),
      // A completion watermark survives idle periods; the next-commit candidate
      // disappears after acknowledgement. -1 explicitly denotes no completion.
      .completed_offset = observation.replay.highest_contiguous_completed_offset.value_or(-1)};
}

std::unique_ptr<sdk::metrics::PushMetricExporter> configured_exporter(
    std::string_view endpoint) noexcept {
  try {
    if (endpoint.empty()) {
      return nullptr;
    }
    otlp::OtlpHttpMetricExporterOptions options;
    options.url = endpoint;
    options.timeout = 1s;
    options.retry_policy_max_attempts = 1;
    options.http_headers.clear();
    options.console_debug = false;
    return otlp::OtlpHttpMetricExporterFactory::Create(options);
  } catch (...) {
    return nullptr;
  }
}
} // namespace

struct MatchingRuntimeTelemetryMetrics::State {
  enum class Availability : std::uint8_t { kMissing, kValid, kUnready };
  static_assert(std::atomic<Availability>::is_always_lock_free);

  struct Registration {
    opentelemetry::nostd::shared_ptr<metrics::ObservableInstrument> instrument;
    metrics::ObservableCallbackPtr callback;
  };

  explicit State(std::int32_t partition)
      : partition_id(partition),
        provider(std::make_unique<sdk::metrics::MeterProvider>(
            std::make_unique<sdk::metrics::ViewRegistry>(),
            sdk::resource::Resource(sdk::resource::ResourceAttributes{
                {"service.name", "matching-engine"}}))) {}

  ~State() {
    // Quiesce the SDK reader before unregistering callbacks or destroying their state.
    provider->Shutdown();
    for (const auto& registration : registrations) {
      registration.instrument->RemoveCallback(registration.callback, this);
    }
  }

  State(const State&) = delete;
  State& operator=(const State&) = delete;
  State(State&&) = delete;
  State& operator=(State&&) = delete;

  template <Value Sample::*member>
  static void observe(metrics::ObserverResult result, void* context) noexcept {
    auto& state = *static_cast<State*>(context);
    const auto value = state.read<member>();
    if (value.has_value()) {
      if (const auto* observer = opentelemetry::nostd::get_if<
              opentelemetry::nostd::shared_ptr<metrics::ObserverResultT<std::int64_t>>>(&result)) {
        (*observer)->Observe(*value, {{"partition", state.partition_id}});
      }
    }
  }

  template <Value Sample::*member>
  Value read() noexcept {
    // Terminal readiness is independent of contention on the scalar snapshot.
    if constexpr (member == &Sample::ready) {
      if (availability.load(std::memory_order_relaxed) == Availability::kUnready) {
        return 0;
      }
    }
    const std::unique_lock lock(mutex, std::try_to_lock);
    if (!lock.owns_lock() || availability.load(std::memory_order_relaxed) != Availability::kValid) {
      return std::nullopt;
    }
    return latest.*member;
  }

  template <Value Sample::*member>
  void add(metrics::Meter& meter, opentelemetry::nostd::string_view name,
           opentelemetry::nostd::string_view description) {
    auto instrument = meter.CreateInt64ObservableGauge(name, description);
    registrations.push_back({instrument, &observe<member>});
    instrument->AddCallback(&observe<member>, this);
  }

  void start(std::unique_ptr<sdk::metrics::PushMetricExporter> exporter) {
    const auto meter = provider->GetMeter("simplematch.matching");
    add<&Sample::updated_at>(*meter, "simplematch.matching.updated_at_epoch_ms", "Source capture time in epoch milliseconds");
    add<&Sample::ready>(*meter, "simplematch.matching.runtime_ready", "Runtime reports ready");
    add<&Sample::partition_open>(*meter, "simplematch.matching.partition_open", "Partition is open and recovery is complete");
    add<&Sample::ownership_permitted>(*meter, "simplematch.matching.ownership_permitted", "Confirmed ownership permission");
    add<&Sample::input_capacity>(*meter, "simplematch.matching.input_ring_capacity", "Input ring capacity");
    add<&Sample::input_occupancy>(*meter, "simplematch.matching.input_ring_occupancy", "Input ring occupancy");
    add<&Sample::output_capacity>(*meter, "simplematch.matching.output_ring_capacity", "Output ring capacity");
    add<&Sample::output_occupancy>(*meter, "simplematch.matching.output_ring_occupancy", "Output ring occupancy");
    add<&Sample::pending_inputs>(*meter, "simplematch.matching.pending_inputs", "Pending inputs");
    add<&Sample::pending_publications>(*meter, "simplematch.matching.pending_publications", "Pending publications");
    add<&Sample::publication_capacity>(*meter, "simplematch.matching.pending_publications_capacity", "Pending publication capacity");
    add<&Sample::completed_offset>(*meter, "simplematch.matching.highest_contiguous_completed_offset",
                                  "Local completion watermark; -1 if unknown, not broker committed");
    sdk::metrics::PeriodicExportingMetricReaderOptions options;
    options.export_interval_millis = 2s;
    options.export_timeout_millis = 1s;
    provider->AddMetricReader(std::make_shared<sdk::metrics::PeriodicExportingMetricReader>(
        std::move(exporter), options));
  }

  void publish(Sample sample) noexcept {
    // Drop the diagnostic sample on contention; the owner never waits for a reader.
    const auto unavailable = sample.ready == 0 ? Availability::kUnready : Availability::kMissing;
    try {
      const std::unique_lock lock(mutex, std::try_to_lock);
      if (lock.owns_lock()) {
        latest = sample;
      }
      availability.store(lock.owns_lock() ? Availability::kValid : unavailable,
                         std::memory_order_relaxed);
    } catch (...) {
      // Do not continue exporting old state if the snapshot cannot be updated.
      availability.store(unavailable, std::memory_order_relaxed);
    }
  }

  const std::int32_t partition_id;
  std::mutex mutex;
  std::atomic<Availability> availability{Availability::kMissing};
  Sample latest{};
  std::vector<Registration> registrations;
  std::unique_ptr<sdk::metrics::MeterProvider> provider;
};

MatchingRuntimeTelemetryMetrics::MatchingRuntimeTelemetryMetrics(
    std::int32_t partition_id, std::string_view endpoint) noexcept
    : MatchingRuntimeTelemetryMetrics(partition_id, configured_exporter(endpoint)) {}

MatchingRuntimeTelemetryMetrics::MatchingRuntimeTelemetryMetrics(
    std::int32_t partition_id,
    std::unique_ptr<sdk::metrics::PushMetricExporter> exporter) noexcept {
  try {
    if (exporter) {
      auto state = std::make_unique<State>(partition_id);
      state->start(std::move(exporter));
      state_ = std::move(state);
    }
  } catch (...) {
    state_.reset();
  }
}

MatchingRuntimeTelemetryMetrics::~MatchingRuntimeTelemetryMetrics() = default;

void MatchingRuntimeTelemetryMetrics::publish(
    const MatchingRuntimeObservation& observation) noexcept {
  if (state_) {
    state_->publish(snapshot(observation));
  }
}

void MatchingRuntimeTelemetryMetrics::publish_unready() noexcept {
  if (state_) {
    state_->availability.store(State::Availability::kUnready, std::memory_order_relaxed);
  }
}

} // namespace simplematch::matching
