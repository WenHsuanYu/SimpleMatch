#pragma once

#include <cstdint>
#include <memory>
#include <string_view>
#include <opentelemetry/sdk/metrics/push_metric_exporter.h>

namespace simplematch::matching {

struct MatchingRuntimeObservation;

/** Best-effort diagnostics from owner-captured values, never admission evidence. */
class MatchingRuntimeTelemetryMetrics {
 public:
  MatchingRuntimeTelemetryMetrics(std::int32_t partition_id, std::string_view endpoint) noexcept;
  MatchingRuntimeTelemetryMetrics(
      std::int32_t partition_id,
      std::unique_ptr<opentelemetry::sdk::metrics::PushMetricExporter> exporter) noexcept;
  ~MatchingRuntimeTelemetryMetrics();
  MatchingRuntimeTelemetryMetrics(const MatchingRuntimeTelemetryMetrics&) = delete;
  MatchingRuntimeTelemetryMetrics& operator=(const MatchingRuntimeTelemetryMetrics&) = delete;
  MatchingRuntimeTelemetryMetrics(MatchingRuntimeTelemetryMetrics&&) = delete;
  MatchingRuntimeTelemetryMetrics& operator=(MatchingRuntimeTelemetryMetrics&&) = delete;

  void publish(const MatchingRuntimeObservation& observation) noexcept;
  /** Invalidate readiness without refreshing the last complete source timestamp. */
  void publish_unready() noexcept;

 private:
  struct State;
  std::unique_ptr<State> state_;
};

} // namespace simplematch::matching
