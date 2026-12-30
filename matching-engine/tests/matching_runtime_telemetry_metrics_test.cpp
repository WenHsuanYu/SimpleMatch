#include "simplematch/matching/runtime/matching_runtime_telemetry_metrics.hpp"

#include <gtest/gtest.h>
#include <chrono>
#include <cstddef>
#include <future>
#include <map>
#include <memory>
#include <opentelemetry/sdk/metrics/export/metric_producer.h>
#include <string>
#include <utility>

#include "simplematch/matching/runtime/matching_runtime_observation.hpp"

namespace simplematch::matching {
namespace {
using namespace std::chrono_literals;
namespace sdk = opentelemetry::sdk;
using Samples = std::map<std::string, std::int64_t>;
constexpr std::size_t kInputCapacity = 8;
constexpr std::size_t kInputOccupancy = 3;
constexpr std::size_t kOutputCapacity = 16;
constexpr std::int64_t kCompletedOffset = 6;
constexpr std::size_t kPendingInputs = 3;
constexpr std::size_t kPendingPublications = 2;
constexpr std::size_t kMaximumPendingPublications = 32;
constexpr std::int64_t kInitialTimestamp = 1000;
constexpr std::int64_t kUpdatedTimestamp = 2000;
constexpr std::int64_t kInitialBootTimestamp = 100;
constexpr std::int64_t kUpdatedBootTimestamp = 200;

void collect_gauges(const sdk::metrics::MetricData& metric, Samples& samples) {
  for (const auto& point : metric.point_data_attr_) {
    const auto* gauge = opentelemetry::nostd::get_if<sdk::metrics::LastValuePointData>(
        &point.point_data);
    if (gauge != nullptr && gauge->is_lastvalue_valid_) {
      samples.emplace(metric.instrument_descriptor.name_,
                      opentelemetry::nostd::get<std::int64_t>(gauge->value_));
    }
  }
}

class BlockingMetricExporter final : public sdk::metrics::PushMetricExporter {
 public:
  BlockingMetricExporter(std::promise<Samples>& first, std::promise<Samples>& next,
                         std::promise<Samples>& terminal,
                         std::shared_future<void> release)
      : first_(first), next_(next), terminal_(terminal), release_(std::move(release)) {}

  sdk::common::ExportResult Export(const sdk::metrics::ResourceMetrics& data) noexcept override {
    Samples samples;
    for (const auto& scope : data.scope_metric_data_) {
      for (const auto& metric : scope.metric_data_) {
        collect_gauges(metric, samples);
      }
    }
    if (!samples.contains("simplematch.matching.runtime_ready")) {
      return sdk::common::ExportResult::kSuccess;
    }
    if (!first_sent_) {
      first_sent_ = true;
      first_.set_value(std::move(samples));
      release_.wait();
    } else if (!next_sent_) {
      next_sent_ = true;
      next_.set_value(std::move(samples));
    } else if (!terminal_sent_ && samples.at("simplematch.matching.runtime_ready") == 0) {
      terminal_sent_ = true;
      terminal_.set_value(std::move(samples));
    }
    return sdk::common::ExportResult::kFailure;
  }

  [[nodiscard]] sdk::metrics::AggregationTemporality GetAggregationTemporality(
      sdk::metrics::InstrumentType) const noexcept override {
    return sdk::metrics::AggregationTemporality::kCumulative;
  }
  bool ForceFlush(std::chrono::microseconds) noexcept override { return true; }
  bool Shutdown(std::chrono::microseconds) noexcept override { return true; }

 private:
  std::promise<Samples>& first_;
  std::promise<Samples>& next_;
  std::promise<Samples>& terminal_;
  std::shared_future<void> release_;
  bool first_sent_{};
  bool next_sent_{};
  bool terminal_sent_{};
};

TEST(MatchingRuntimeTelemetryMetricsTest, CapturesSourceFactsWithoutWaitingForFailedExport) {
  constexpr std::int32_t partition = 2;
  std::promise<Samples> first;
  std::promise<Samples> next;
  std::promise<Samples> terminal;
  auto first_result = first.get_future();
  auto next_result = next.get_future();
  auto terminal_result = terminal.get_future();
  std::promise<void> release;
  MatchingRuntimeTelemetryMetrics telemetry(partition, std::make_unique<BlockingMetricExporter>(
      first, next, terminal, release.get_future().share()));
  MatchingRuntimeObservation observation{
      .partition_id = partition,
      .owner_id = {},
      .artifact_id = {},
      .identity = {},
      .metrics = {.input_capacity = kInputCapacity, .input_occupancy = kInputOccupancy,
                  .output_capacity = kOutputCapacity},
      .replay = {.state = PartitionSessionState::kOpen,
                 .highest_contiguous_completed_offset = kCompletedOffset,
                 .next_commit_offset = {},
                 .pending_input_count = kPendingInputs,
                 .pending_publication_count = kPendingPublications,
                 .maximum_pending_publications = kMaximumPendingPublications,
                 .reason = {}},
      .runtime_state = "READY",
      .updated_at_epoch_ms = kInitialTimestamp,
      .updated_at_boottime_ms = kInitialBootTimestamp};
  const auto deadline = std::chrono::steady_clock::now() + 5s;
  while (first_result.wait_for(0s) != std::future_status::ready &&
         std::chrono::steady_clock::now() < deadline) {
    telemetry.publish(observation);
    if (first_result.wait_for(100ms) == std::future_status::ready) {
      break;
    }
  }
  const auto first_state = first_result.wait_for(0s);
  observation.replay.highest_contiguous_completed_offset.reset();
  observation.updated_at_epoch_ms = kUpdatedTimestamp;
  observation.updated_at_boottime_ms = kUpdatedBootTimestamp;
  auto owner = std::async(std::launch::async, [&telemetry, &observation] {
    telemetry.publish(observation);
  });
  const auto owner_state = owner.wait_for(1s);
  release.set_value();
  owner.get();
  ASSERT_EQ(first_state, std::future_status::ready);
  EXPECT_EQ(owner_state, std::future_status::ready);
  const auto initial = first_result.get();
  EXPECT_EQ(initial.at("simplematch.matching.updated_at_epoch_ms"), kInitialTimestamp);
  EXPECT_EQ(initial.at("simplematch.matching.runtime_ready"), 1);
  EXPECT_EQ(initial.at("simplematch.matching.input_ring_occupancy"), kInputOccupancy);
  EXPECT_EQ(initial.at("simplematch.matching.pending_publications"), kPendingPublications);
  EXPECT_EQ(initial.at("simplematch.matching.highest_contiguous_completed_offset"), kCompletedOffset);
  ASSERT_EQ(next_result.wait_for(5s), std::future_status::ready);
  const auto updated = next_result.get();
  EXPECT_EQ(updated.at("simplematch.matching.updated_at_epoch_ms"), kUpdatedTimestamp);
  EXPECT_EQ(updated.at("simplematch.matching.highest_contiguous_completed_offset"), -1);
  telemetry.publish_unready();
  ASSERT_EQ(terminal_result.wait_for(5s), std::future_status::ready);
  const auto stopped = terminal_result.get();
  // The SDK may retain the last gauge sample. Never restamp old full observations.
  if (stopped.contains("simplematch.matching.updated_at_epoch_ms")) {
    EXPECT_EQ(stopped.at("simplematch.matching.updated_at_epoch_ms"), kUpdatedTimestamp);
  }
  EXPECT_EQ(stopped.at("simplematch.matching.runtime_ready"), 0);
}

} // namespace
} // namespace simplematch::matching
