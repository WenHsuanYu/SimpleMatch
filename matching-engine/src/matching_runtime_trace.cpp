#include "simplematch/matching/runtime/matching_runtime_trace.hpp"

#include <chrono>
#include <cstddef>
#include <opentelemetry/exporters/otlp/otlp_http_exporter_factory.h>
#include <opentelemetry/exporters/otlp/otlp_http_exporter_options.h>
#include <opentelemetry/sdk/resource/resource.h>
#include <opentelemetry/sdk/trace/batch_span_processor.h>
#include <opentelemetry/sdk/trace/tracer_provider.h>
#include <opentelemetry/trace/span.h>
#include <opentelemetry/trace/tracer.h>
#include <utility>

namespace simplematch::matching {
namespace {
namespace otlp = opentelemetry::exporter::otlp;
namespace sdk = opentelemetry::sdk;
namespace trace = opentelemetry::trace;
using namespace std::chrono_literals;

constexpr std::size_t kMaxTraceQueueSize = 128;
constexpr std::size_t kMaxTraceBatchSize = 32;

std::unique_ptr<sdk::trace::SpanExporter> configured_exporter(std::string_view endpoint) noexcept {
  try {
    if (endpoint.empty()) {
      return nullptr;
    }
    otlp::OtlpHttpExporterOptions options;
    options.url = endpoint;
    options.timeout = 1s;
    options.retry_policy_max_attempts = 1;
    options.http_headers.clear();
    options.console_debug = false;
    return otlp::OtlpHttpExporterFactory::Create(options);
  } catch (...) {
    return nullptr;
  }
}
} // namespace

struct MatchingRuntimeTrace::State {
  std::int32_t partition_id;
  std::unique_ptr<sdk::trace::TracerProvider> provider;
  opentelemetry::nostd::shared_ptr<trace::Span> recovery;
};

MatchingRuntimeTrace::MatchingRuntimeTrace(std::int32_t partition_id, std::string_view endpoint) noexcept
    : MatchingRuntimeTrace(partition_id, configured_exporter(endpoint)) {}

MatchingRuntimeTrace::MatchingRuntimeTrace(
    std::int32_t partition_id, std::unique_ptr<sdk::trace::SpanExporter> exporter) noexcept {
  try {
    if (!exporter) {
      return;
    }
    sdk::trace::BatchSpanProcessorOptions batch;
    batch.max_queue_size = kMaxTraceQueueSize;
    batch.max_export_batch_size = kMaxTraceBatchSize;
    batch.schedule_delay_millis = 500ms;
    auto processor = std::make_unique<sdk::trace::BatchSpanProcessor>(
        std::move(exporter), batch);
    auto provider = std::make_unique<sdk::trace::TracerProvider>(
        std::move(processor), sdk::resource::Resource::Create({{"service.name", "matching-engine"}}));
    state_ = std::make_unique<State>(State{partition_id, std::move(provider), {}});
  } catch (...) {
    // Diagnostics are deliberately disabled if initialization fails.
    state_.reset();
  }
}

MatchingRuntimeTrace::~MatchingRuntimeTrace() {
  if (state_ && state_->recovery) {
    state_->recovery->SetStatus(trace::StatusCode::kError);
    state_->recovery->End();
  }
}

void MatchingRuntimeTrace::start_recovery() noexcept {
  if (state_) {
    state_->recovery = state_->provider->GetTracer("simplematch.matching")->StartSpan(
        "matching.partition.recovery", {{"partition", state_->partition_id}});
  }
}

void MatchingRuntimeTrace::ready() noexcept {
  if (state_ && state_->recovery) {
    state_->recovery->SetStatus(trace::StatusCode::kOk);
    state_->recovery->End();
    state_->recovery = nullptr;
  }
}

} // namespace simplematch::matching
