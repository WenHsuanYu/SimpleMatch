#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <exception>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

#include "simplematch/matching/runtime/partition_replay_coordinator.hpp"
#include "simplematch/v1/matching.pb.h"

namespace simplematch::matching {
namespace {

constexpr std::size_t kEventKeyByteLength = 20;
constexpr std::size_t kUuidByteLength = 16;
constexpr int kMostSignificantIntByteIndex = 3;
constexpr int kBitsPerByte = std::numeric_limits<std::uint8_t>::digits;
constexpr unsigned int kByteMask = 0xFFU;

std::int64_t bounded_batch_end(std::int64_t first_offset,
                               std::int64_t end_offset,
                               std::size_t maximum_records) {
  const auto available = static_cast<std::uintmax_t>(end_offset - first_offset);
  const auto width =
      std::min(available, static_cast<std::uintmax_t>(maximum_records));
  return first_offset + static_cast<std::int64_t>(width);
}

std::string encode_expected_event_key(const CoreUuid& command_id,
                                      std::int32_t output_index) {
  std::array<unsigned char, kEventKeyByteLength> key{};
  std::memcpy(key.data(), command_id.bytes.data(), kUuidByteLength);
  const auto unsigned_index = static_cast<std::uint32_t>(output_index);
  for (int byte = 0; byte <= kMostSignificantIntByteIndex; ++byte) {
    const int shift = (kMostSignificantIntByteIndex - byte) * kBitsPerByte;
    key.at(kUuidByteLength + static_cast<std::size_t>(byte)) =
        static_cast<unsigned char>((unsigned_index >> shift) & kByteMask);
  }
  std::string bytes(key.size(), '\0');
  std::memcpy(bytes.data(), key.data(), key.size());
  return bytes;
}

bool matches_expected_event_type(
    const simplematch::v1::matching::MatchingEvent& parsed,
    CoreEventType expected) {
  using WireType = simplematch::v1::matching::MatchingEventType;
  using EventCase = simplematch::v1::matching::MatchingEvent::EventCase;
  switch (expected) {
    case CoreEventType::kOrderRested:
      return parsed.event_type() == WireType::MATCHING_EVENT_TYPE_ORDER_RESTED &&
             parsed.event_case() == EventCase::kOrderRested;
    case CoreEventType::kTradeExecuted:
      return parsed.event_type() == WireType::MATCHING_EVENT_TYPE_TRADE_EXECUTED &&
             parsed.event_case() == EventCase::kTradeExecuted;
    case CoreEventType::kOrderCancelled:
      return parsed.event_type() == WireType::MATCHING_EVENT_TYPE_ORDER_CANCELLED &&
             parsed.event_case() == EventCase::kOrderCancelled;
    case CoreEventType::kOrderExpired:
      return parsed.event_type() == WireType::MATCHING_EVENT_TYPE_ORDER_EXPIRED &&
             parsed.event_case() == EventCase::kOrderExpired;
  }
  return false;
}

bool matches_pinned_event_identity(
    const simplematch::v1::matching::MatchingEvent& parsed,
    const DirectKafkaPartitionAssignment& assignment,
    const PinnedMatchingIdentity& identity) {
  if (parsed.schema_version() != identity.event_schema_version ||
      parsed.partition_id() != assignment.partition ||
      parsed.trading_session_id() != identity.trading_session_id ||
      parsed.routing_algorithm_version() != identity.routing_algorithm_version ||
      !parsed.has_artifact_identity()) {
    return false;
  }
  const std::string artifact = parsed.artifact_identity().trading_day() + ":" +
                               parsed.artifact_identity().content_sha256();
  return artifact == identity.artifact_identity;
}

struct StrictTimeValidationState {
  const DirectKafkaPartitionAssignment& assignment;
  const PinnedMatchingIdentity& identity;
  RecoveryNextOffset boundary{};
  std::int64_t end_offset{};
  std::optional<std::int64_t> previous_offset;
  std::optional<std::int64_t> restored_floor;
};

struct ExpectedReplaySummary {
  std::int64_t source_input_offset{};
  std::int32_t output_index{};
  CoreUuid source_command_id{};
  CoreEventType type{CoreEventType::kOrderRested};
};

std::optional<std::string_view> verify_retained_event_record(
    StrictTimeValidationState& state,
    const RetainedMatchingEventRecord& record,
    const ExpectedReplaySummary& expected) {
  if (record.offset < 0 || record.offset >= state.end_offset ||
      (state.previous_offset.has_value() && record.offset <= *state.previous_offset)) {
    return "MATCHING_STRICT_TIME_HISTORY_ORDER_INVALID";
  }
  state.previous_offset = record.offset;
  simplematch::v1::matching::MatchingEvent parsed;
  if (!parsed.ParseFromString(record.value)) {
    return "MATCHING_STRICT_TIME_HISTORY_INVALID";
  }
  if (!matches_pinned_event_identity(parsed, state.assignment, state.identity)) {
    return "MATCHING_STRICT_TIME_HISTORY_INCOMPATIBLE";
  }
  const std::string expected_key =
      encode_expected_event_key(expected.source_command_id, expected.output_index);
  if (parsed.source_input_offset() != expected.source_input_offset ||
      parsed.source_input_offset() >= state.boundary.value ||
      parsed.output_index() != expected.output_index ||
      parsed.event_id() != expected_key || record.key != expected_key ||
      !matches_expected_event_type(parsed, expected.type)) {
    return "MATCHING_STRICT_TIME_HISTORY_MISMATCH";
  }
  if (expected.type != CoreEventType::kTradeExecuted) {
    return std::nullopt;
  }
  if (!parsed.trade_executed().has_executed_at_unix_ms() ||
      parsed.trade_executed().executed_at_unix_ms() < 0) {
    return "MATCHING_STRICT_TIME_HISTORY_INVALID";
  }
  const std::int64_t timestamp = parsed.trade_executed().executed_at_unix_ms();
  if (state.restored_floor.has_value() && timestamp < *state.restored_floor) {
    return "MATCHING_STRICT_TIME_HISTORY_NON_MONOTONIC";
  }
  state.restored_floor = timestamp;
  return std::nullopt;
}

}  // namespace

PartitionReplayCoordinator::RecoveryPreparation
PartitionReplayCoordinator::prepare_recovery(
    DirectPartitionKafkaConsumer& consumer,
    RecoveryNextOffset expected_boundary,
    const std::atomic<bool>& shutdown_requested) const {
  const auto offsets = consumer.offsets();
  if (!offsets.committed_offset || *offsets.committed_offset < 0) {
    return PreparationFailure{"MATCHING_RECOVERY_SOURCE_BOUNDARY_INVALID"};
  }
  if (offsets.committed_offset != expected_boundary.value) {
    return PreparationFailure{"MATCHING_TRANSACTION_RECOVERY_BOUNDARY_CHANGED"};
  }
  const RecoveryNextOffset committed{*offsets.committed_offset};
  const RecordOffset earliest{offsets.earliest_retained_offset};
  if (earliest.value < 0 || offsets.end_offset < earliest.value ||
      committed.value > offsets.end_offset) {
    return PreparationFailure{"MATCHING_RECOVERY_SOURCE_BOUNDARY_INVALID"};
  }
  // One immutable Local session starts at offset zero. Later identical Open
  // Barriers are duplicates, not snapshots.
  if (earliest.value != 0) {
    return PreparationFailure{"MATCHING_OPEN_BARRIER_NOT_RETAINED"};
  }
  if (shutdown_requested.load(std::memory_order_relaxed)) {
    return RecoveryCancelled{};
  }
  if (committed.value == 0) {
    return NoReplay{};
  }
  const auto opening =
      consumer.read_retained_batch(RecordOffset{0}, RecoveryNextOffset{1}, 1);
  if (opening.size() != 1 || opening.front().offset != 0 ||
      !is_recovery_open_barrier(opening.front())) {
    return PreparationFailure{"MATCHING_RECOVERY_OPEN_BARRIER_INVALID"};
  }
  return ReplayPlan{committed};
}

PartitionReplayCoordinator::RecoveryExecution
PartitionReplayCoordinator::execute_recovery(
    DirectPartitionKafkaConsumer& consumer, const ReplayPlan& plan,
    const ThreadedRecoveryStep& execution_step,
    const std::atomic<bool>& shutdown_requested) {
  if (state_ != PartitionSessionState::kAwaitingOpen || active_command_) {
    return stopped_recovery(fail_closed("MATCHING_REPLAY_STATE_INVALID"), 0);
  }
  return replay_range(consumer, plan.boundary_, execution_step, shutdown_requested);
}

PartitionReplayCoordinator::RecoveryExecution
PartitionReplayCoordinator::replay_range(
    DirectPartitionKafkaConsumer& consumer, RecoveryNextOffset boundary,
    const ThreadedRecoveryStep& execution_step,
    const std::atomic<bool>& shutdown_requested) {
  expected_next_input_offset_ = 0;
  std::int64_t next = 0;
  const auto capacity = publication_.input_capacity();
  while (next < boundary.value) {
    if (shutdown_requested.load(std::memory_order_relaxed)) {
      return RecoveryCancelled{};
    }
    const auto batch_end = bounded_batch_end(next, boundary.value, capacity);
    const auto batch = consumer.read_retained_batch(
        RecordOffset{next}, RecoveryNextOffset{batch_end}, capacity);
    if (batch.empty()) {
      return stopped_recovery(fail_retention("MATCHING_REPLAY_RETENTION_GAP"),
                              next);
    }
    if (batch.size() > capacity ||
        batch.size() > static_cast<std::size_t>(batch_end - next)) {
      return stopped_recovery(
          fail_closed("MATCHING_REPLAY_BATCH_CAPACITY_EXCEEDED"), next);
    }
    for (const auto& record : batch) {
      if (record.offset != next) {
        return stopped_recovery(fail_retention("MATCHING_REPLAY_RETENTION_GAP"), next);
      }
      if (shutdown_requested.load(std::memory_order_relaxed)) {
        return RecoveryCancelled{};
      }
      const auto result = ingest_internal(record, true, false);
      if (result != PartitionReplayResult::kAccepted &&
          result != PartitionReplayResult::kDuplicate) {
        return stopped_recovery(result, next);
      }
      if (result == PartitionReplayResult::kAccepted &&
          execution_step() != ThreadedRecoveryStepResult::kCompleted) {
        record_runtime_failure("MATCHING_REPLAY_EXECUTION_STEP_FAILED");
        return stopped_recovery(PartitionReplayResult::kFailedClosed, next);
      }
      ++next;
    }
  }
  if (shutdown_requested.load(std::memory_order_relaxed)) {
    return RecoveryCancelled{};
  }
  return complete_recovery(boundary);
}

PartitionReplayCoordinator::RecoveryExecution
PartitionReplayCoordinator::complete_recovery(RecoveryNextOffset boundary) {
  if (state_ == PartitionSessionState::kFailedClosed) {
    return stopped_recovery(PartitionReplayResult::kFailedClosed, boundary.value);
  }
  const auto completion_last = boundary.value - 1;
  if (publication_.highest_contiguous_completed_offset() != completion_last ||
      (state_ != PartitionSessionState::kOpen && state_ != PartitionSessionState::kClosed) ||
      active_command_) {
    return stopped_recovery(fail_closed("MATCHING_REPLAY_INCOMPLETE"),
                            boundary.value);
  }
  if (!publication_.restore_committed(completion_last)) {
    return stopped_recovery(
        fail_closed("MATCHING_REPLAY_COMMIT_WATERMARK_INVALID"), boundary.value);
  }
  return Recovered{boundary};
}

bool PartitionReplayCoordinator::restore_strict_execution_time_floor(
    CommittedEventHistoryReader* reader,
    RecoveryNextOffset boundary,
    const std::atomic<bool>& shutdown_requested) {
  if (execution_time_policy_ == ExecutionTimePolicy::kAllowClockRegression) {
    return true;
  }
  if (state_ == PartitionSessionState::kFailedClosed) {
    return false;
  }
  if (reader == nullptr) {
    static_cast<void>(fail_closed("MATCHING_STRICT_TIME_READER_MISSING"));
    return false;
  }
  RetainedMatchingEventHistory history;
  try {
    history = reader->read_committed_history(assignment_.partition, shutdown_requested);
  } catch (const std::exception&) {
    static_cast<void>(fail_closed("MATCHING_STRICT_TIME_HISTORY_READ_FAILED"));
    return false;
  }
  if (shutdown_requested.load(std::memory_order_relaxed)) {
    return false;
  }
  if (history.earliest_retained_offset != 0 || history.end_offset < 0) {
    static_cast<void>(fail_closed("MATCHING_STRICT_TIME_HISTORY_RETENTION_INSUFFICIENT"));
    return false;
  }
  if (history.committed_records.size() != replay_expected_events_.size()) {
    static_cast<void>(fail_closed("MATCHING_STRICT_TIME_HISTORY_MISMATCH"));
    return false;
  }
  StrictTimeValidationState validation_state{
      .assignment = assignment_,
      .identity = identity_,
      .boundary = boundary,
      .end_offset = history.end_offset};
  for (std::size_t index = 0; index < history.committed_records.size(); ++index) {
    const auto& expected = replay_expected_events_[index];
    const ExpectedReplaySummary summary{
        .source_input_offset = expected.source_input_offset,
        .output_index = expected.output_index,
        .source_command_id = expected.source_command_id,
        .type = expected.type};
    if (const auto error = verify_retained_event_record(
            validation_state, history.committed_records[index], summary)) {
      static_cast<void>(fail_closed(std::string(*error)));
      return false;
    }
  }
  replay_expected_events_.clear();
  last_committed_trade_time_ms_ = validation_state.restored_floor;
  return true;
}

PartitionReplayCoordinator::RecoveryStopped
PartitionReplayCoordinator::stopped_recovery(
    PartitionReplayResult result, std::int64_t offset) const {
  if (!failure_reason_.empty()) {
    return {result, offset, failure_reason_};
  }
  switch (result) {
    case PartitionReplayResult::kInputBackpressured:
      return {result, offset, "MATCHING_REPLAY_INPUT_BACKPRESSURED"};
    case PartitionReplayResult::kOutputBackpressured:
      return {result, offset, "MATCHING_REPLAY_OUTPUT_BACKPRESSURED"};
    default:
      return {result, offset, "MATCHING_STARTUP_REPLAY_FAILED"};
  }
}

}  // namespace simplematch::matching
