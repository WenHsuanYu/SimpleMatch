#pragma once

#include <cstdint>
#include <memory>
#include <string_view>
#include <opentelemetry/sdk/trace/exporter.h>

namespace simplematch::matching {

// Optional diagnostic span for the initial partition recovery. Never an
// admission input, and never flushes on the owner thread while it holds a Lease.
class MatchingRuntimeTrace {
 public:
  MatchingRuntimeTrace(std::int32_t partition_id, std::string_view endpoint) noexcept;
  MatchingRuntimeTrace(std::int32_t partition_id,
                       std::unique_ptr<opentelemetry::sdk::trace::SpanExporter> exporter) noexcept;
  ~MatchingRuntimeTrace();
  MatchingRuntimeTrace(const MatchingRuntimeTrace&) = delete;
  MatchingRuntimeTrace& operator=(const MatchingRuntimeTrace&) = delete;
  MatchingRuntimeTrace(MatchingRuntimeTrace&&) = delete;
  MatchingRuntimeTrace& operator=(MatchingRuntimeTrace&&) = delete;

  void start_recovery() noexcept;
  void ready() noexcept;

 private:
  struct State;
  std::unique_ptr<State> state_;
};

} // namespace simplematch::matching
