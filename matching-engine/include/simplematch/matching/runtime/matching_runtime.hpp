#pragma once

#include "simplematch/matching/core/deterministic_matching_core.hpp"
#include "simplematch/matching/disruptor/spsc_channel.hpp"
#include "simplematch/matching/runtime/input_sequence.hpp"

#include <cstddef>
#include <cstdint>
#include <atomic>
#include <memory>
#include <optional>
#include <variant>

namespace simplematch::matching {

enum class MatchingRuntimeStep {
  kNoInput,
  kOutputBackpressured,
  kProcessed
};

using MatchingRuntimeResult = std::variant<MatchingRuntimeStep, MatchingProcessResult>;

[[nodiscard]] const char* matching_core_rejection_reason(MatchingProcessResult result) noexcept;
[[nodiscard]] std::size_t matching_output_ring_capacity(std::size_t maximum_output_events);

struct RuntimeEventOutput {
  InputSequence input_sequence;
  std::size_t output_index;
  CoreEvent event;
};

struct RuntimeEndOfInput {
  InputSequence input_sequence;
  std::size_t output_count;
};

/** Transport-independent output produced by the single Matching writer. */
using RuntimeOutput = std::variant<RuntimeEventOutput, RuntimeEndOfInput>;

/** Read-only queue measurements exported to an infrastructure-side evidence writer. */
struct MatchingRuntimeMetrics {
  std::size_t input_capacity{};
  std::size_t input_occupancy{};
  std::size_t input_high_watermark{};
  std::size_t output_capacity{};
  std::size_t output_occupancy{};
  std::size_t output_high_watermark{};
};

/**
 * Owns the preallocated command and event rings around one strictly single-writer matching core.
 *
 * <p>Kafka polling and publication remain adapters outside this type. The runtime preserves an
 * input command in its ring until the output ring has enough fixed capacity for its worst case.
 */
class MatchingRuntime {
public:
  MatchingRuntime(
      std::unique_ptr<DeterministicMatchingCore> core,
      std::size_t input_capacity);

  [[nodiscard]] std::optional<InputSequence> next_input_sequence() const noexcept;
  [[nodiscard]] bool can_submit() const noexcept;
  [[nodiscard]] std::optional<InputSequence> submit(CoreCommand command);
  /** Reserves a sequence for an input that was accepted but needs no core execution. */
  [[nodiscard]] std::optional<InputSequence> reserve_input_sequence();
  [[nodiscard]] MatchingRuntimeResult process_one();
  [[nodiscard]] std::size_t input_size() const;
  [[nodiscard]] std::size_t output_size() const;
  [[nodiscard]] std::size_t maximum_output_events() const;
  [[nodiscard]] std::optional<RuntimeOutput> take_output();
  [[nodiscard]] MatchingRuntimeMetrics metrics() const;

private:
  struct RuntimeInput {
    InputSequence sequence;
    CoreCommand command;
  };

  std::unique_ptr<DeterministicMatchingCore> core_;
  disruptor::DisruptorSpscChannel<RuntimeInput> input_ring_;
  disruptor::DisruptorSpscChannel<RuntimeOutput> output_ring_;
  std::atomic<std::size_t> input_high_watermark_;
  std::atomic<std::size_t> output_high_watermark_;
  InputSequence next_input_sequence_{};
};

} // namespace simplematch::matching
