#include "simplematch/matching/runtime/matching_runtime_trace.hpp"

#include <gtest/gtest.h>
#include <chrono>
#include <future>
#include <memory>
#include <opentelemetry/exporters/memory/in_memory_span_exporter.h>
#include <utility>

namespace simplematch::matching {
namespace {
using namespace std::chrono_literals;
namespace sdk_trace = opentelemetry::sdk::trace;
namespace sdk_common = opentelemetry::sdk::common;

class BlockingFailedExporter final : public sdk_trace::SpanExporter {
 public:
  BlockingFailedExporter(std::promise<void>& entered, std::shared_future<void> release)
      : entered_(entered), release_(std::move(release)) {}

  std::unique_ptr<sdk_trace::Recordable> MakeRecordable() noexcept override {
    return std::make_unique<sdk_trace::SpanData>();
  }
  sdk_common::ExportResult Export(const opentelemetry::nostd::span<
      std::unique_ptr<sdk_trace::Recordable>>&) noexcept override {
    entered_.set_value();
    release_.wait();
    return sdk_common::ExportResult::kFailure;
  }
  bool ForceFlush(std::chrono::microseconds) noexcept override { return true; }
  bool Shutdown(std::chrono::microseconds) noexcept override { return true; }

 private:
  std::promise<void>& entered_;
  std::shared_future<void> release_;
};

TEST(MatchingRuntimeTraceTest, EmitsOneSuccessfulRecoverySpan) {
  constexpr std::int32_t partition = 2;
  auto exporter = std::make_unique<opentelemetry::exporter::memory::InMemorySpanExporter>();
  const auto data = exporter->GetData();
  {
    MatchingRuntimeTrace trace(partition, std::move(exporter));
    trace.start_recovery();
    trace.ready();
    trace.ready();
  }
  const auto spans = data->GetSpans();
  ASSERT_EQ(spans.size(), 1U);
  EXPECT_EQ(spans.front()->GetName(), "matching.partition.recovery");
  EXPECT_EQ(spans.front()->GetStatus(), opentelemetry::trace::StatusCode::kOk);
  EXPECT_FALSE(spans.front()->GetParentSpanId().IsValid());
  EXPECT_EQ(spans.front()->GetAttributes().size(), 1U);
  EXPECT_TRUE(spans.front()->GetAttributes().contains("partition"));
}

TEST(MatchingRuntimeTraceTest, UnfinishedRecoveryIsNotSuccessful) {
  auto exporter = std::make_unique<opentelemetry::exporter::memory::InMemorySpanExporter>();
  const auto data = exporter->GetData();
  {
    MatchingRuntimeTrace trace(1, std::move(exporter));
    trace.start_recovery();
  }
  const auto spans = data->GetSpans();
  ASSERT_EQ(spans.size(), 1U);
  EXPECT_EQ(spans.front()->GetStatus(), opentelemetry::trace::StatusCode::kError);
}

TEST(MatchingRuntimeTraceTest, DisabledExporterDoesNotAffectLifecycle) {
  MatchingRuntimeTrace trace(0, std::string_view{});
  trace.start_recovery();
  trace.ready();
}

TEST(MatchingRuntimeTraceTest, FailedExportDoesNotPreventRecoveryCompletion) {
  std::promise<void> entered;
  auto exporting = entered.get_future();
  std::promise<void> release;
  MatchingRuntimeTrace trace(0, std::make_unique<BlockingFailedExporter>(
                                    entered, release.get_future().share()));
  auto owner = std::async(std::launch::async, [&trace] {
    trace.start_recovery();
    trace.ready();
  });
  const auto export_state = exporting.wait_for(5s);
  const auto owner_state = owner.wait_for(5s);
  // Release the diagnostic worker even if the owner blocked or export never ran.
  release.set_value();
  owner.get();
  EXPECT_EQ(export_state, std::future_status::ready);
  EXPECT_EQ(owner_state, std::future_status::ready);
}

} // namespace
} // namespace simplematch::matching
