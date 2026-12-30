#include "simplematch/matching/runtime/matching_runtime.hpp"

#include <atomic>
#include <bit>
#include <cstddef>
#include <limits>
#include <memory>
#include <optional>
#include <stdexcept>
#include <utility>

#include "simplematch/matching/core/deterministic_matching_core.hpp"
#include "simplematch/matching/disruptor/disruptor.hpp"
#include "simplematch/matching/runtime/input_sequence.hpp"

namespace simplematch::matching {
namespace {

void update_high_watermark(std::atomic<std::size_t> &watermark, std::size_t value) {
  auto previous = watermark.load(std::memory_order_relaxed);
  while (previous < value &&
         !watermark.compare_exchange_weak(
             previous, value, std::memory_order_relaxed, std::memory_order_relaxed)) {
  }
}

} // namespace

const char* matching_core_rejection_reason(MatchingProcessResult result) noexcept {
  switch (result) {
    case MatchingProcessResult::kPartitionMismatch:
      return "MATCHING_CORE_PARTITION_MISMATCH";
    case MatchingProcessResult::kInvalidCommand:
      return "MATCHING_CORE_INVALID_COMMAND";
    case MatchingProcessResult::kUnknownInstrument:
      return "MATCHING_CORE_UNKNOWN_INSTRUMENT";
    case MatchingProcessResult::kOrderBookFull:
      return "MATCHING_CORE_ORDER_BOOK_FULL";
    case MatchingProcessResult::kApplied:
      break;
  }
  return "MATCHING_CORE_RESULT_UNEXPECTED";
}

std::size_t matching_output_ring_capacity(std::size_t maximum_output_events) {
  constexpr auto maximum_ring = std::bit_floor(
      static_cast<std::size_t>(std::numeric_limits<disruptor::SequenceNumber>::max()));
  // One additional slot is required for the end-of-input marker.
  if (maximum_output_events >= maximum_ring) {
    throw std::invalid_argument("Matching output ring capacity is too large");
  }
  return std::bit_ceil(maximum_output_events + 1);
}

MatchingRuntime::MatchingRuntime(
    std::unique_ptr<DeterministicMatchingCore> core,
    std::size_t input_capacity)
    : core_(core != nullptr
                ? std::move(core)
                : throw std::invalid_argument(
                      "matching runtime requires one core")),
      input_ring_(input_capacity),
      output_ring_(matching_output_ring_capacity(core_->maximum_output_events())) {}

std::optional<InputSequence> MatchingRuntime::next_input_sequence() const noexcept {
  if (next_input_sequence_ == std::numeric_limits<InputSequence>::max()) {
    return std::nullopt;
  }
  return next_input_sequence_;
}

bool MatchingRuntime::can_submit() const noexcept {
  return next_input_sequence_ != std::numeric_limits<InputSequence>::max() &&
         input_ring_.available_to_write() > 0;
}

std::optional<InputSequence> MatchingRuntime::submit(CoreCommand command) {
  if (next_input_sequence_ == std::numeric_limits<InputSequence>::max()) {
    return std::nullopt;
  }
  const InputSequence sequence = next_input_sequence_;
  if (!input_ring_.try_push(
          RuntimeInput{.sequence = sequence, .command = command})) {
    return std::nullopt;
  }
  update_high_watermark(input_high_watermark_, input_ring_.size());
  ++next_input_sequence_;
  return sequence;
}

std::optional<InputSequence> MatchingRuntime::reserve_input_sequence() {
  if (next_input_sequence_ == std::numeric_limits<InputSequence>::max()) {
    return std::nullopt;
  }
  return next_input_sequence_++;
}

MatchingRuntimeResult MatchingRuntime::process_one() {
  if (input_ring_.size() == 0) {
    return MatchingRuntimeStep::kNoInput;
  }
  const std::size_t required_output_slots = core_->maximum_output_events() + 1;
  if (output_ring_.available_to_write() < required_output_slots) {
    return MatchingRuntimeStep::kOutputBackpressured;
  }
  auto command = input_ring_.try_pop();
  if (!command.has_value()) {
    return MatchingRuntimeStep::kNoInput;
  }
  const auto result = core_->process(command->command);
  if (result != MatchingProcessResult::kApplied) {
    return result;
  }
  std::size_t output_index = 0;
  for (const CoreEvent &event : core_->events()) {
    if (!output_ring_.try_push(
            RuntimeEventOutput{.input_sequence = command->sequence,
                               .output_index = output_index,
                               .event = event})) {
      throw std::logic_error("The Output Ring rejected a slot after the writer checked capacity");
    }
    update_high_watermark(output_high_watermark_, output_ring_.size());
    ++output_index;
  }
  if (!output_ring_.try_push(RuntimeEndOfInput{
          .input_sequence = command->sequence, .output_count = output_index})) {
    throw std::logic_error("The Output Ring rejected the reserved end-of-input marker");
  }
  update_high_watermark(output_high_watermark_, output_ring_.size());
  return MatchingRuntimeStep::kProcessed;
}

std::size_t MatchingRuntime::input_size() const {
  return input_ring_.size();
}

std::size_t MatchingRuntime::output_size() const {
  return output_ring_.size();
}

std::size_t MatchingRuntime::maximum_output_events() const {
  return core_->maximum_output_events();
}

std::optional<RuntimeOutput> MatchingRuntime::take_output() {
  return output_ring_.try_pop();
}

MatchingRuntimeMetrics MatchingRuntime::metrics() const {
  return {.input_capacity = input_ring_.capacity(),
          .input_occupancy = input_ring_.size(),
          .input_high_watermark =
              input_high_watermark_.load(std::memory_order_relaxed),
          .output_capacity = output_ring_.capacity(),
          .output_occupancy = output_ring_.size(),
          .output_high_watermark =
              output_high_watermark_.load(std::memory_order_relaxed)};
}

} // namespace simplematch::matching
