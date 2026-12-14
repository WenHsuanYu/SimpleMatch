#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <span>
#include <utility>
#include <variant>
#include <vector>

#include "simplematch/matching/runtime/partition_replay_coordinator.hpp"

namespace simplematch::matching {
namespace {

RetainedRecordBatchReader span_batch_reader(
    std::span<const AssignedCommandRecord> retained_records) {
  return [retained_records](std::int64_t first_offset, std::int64_t end_offset,
                            std::size_t maximum_records) {
    std::vector<AssignedCommandRecord> batch;
    if (maximum_records == 0) {
      return batch;
    }
    batch.reserve(maximum_records);
    for (const auto& record : retained_records) {
      if (record.offset >= first_offset && record.offset < end_offset) {
        batch.push_back(record);
        if (batch.size() == maximum_records) {
          break;
        }
      }
    }
    return batch;
  };
}

std::int64_t bounded_batch_end(std::int64_t first_offset,
                               std::int64_t end_offset,
                               std::size_t maximum_records) {
  const auto available = static_cast<std::uintmax_t>(end_offset - first_offset);
  const auto width =
      std::min(available, static_cast<std::uintmax_t>(maximum_records));
  return first_offset + static_cast<std::int64_t>(width);
}

// Structural traversal errors are distinct from command execution failures.
enum class TraversalFailure { kGap, kOversize };
using TraversalStop = std::variant<TraversalFailure, PartitionReplayResult>;

template <typename Range, typename Visitor>
[[nodiscard]] std::optional<TraversalStop> traverse_retained(
    const Range& range, std::size_t capacity,
    const RetainedRecordBatchReader& reader, Visitor visitor) {
  auto next = range.first().value;
  const auto end = range.end().value;
  while (next < end) {
    const auto batch_end = bounded_batch_end(next, end, capacity);
    const auto batch = reader(next, batch_end, capacity);
    if (batch.empty()) {
      return TraversalFailure::kGap;
    }
    if (batch.size() > capacity ||
        batch.size() > static_cast<std::size_t>(batch_end - next)) {
      return TraversalFailure::kOversize;
    }
    for (const auto& record : batch) {
      if (record.offset != next) {
        return TraversalFailure::kGap;
      }
      if (const auto result = visitor(record)) {
        return *result;
      }
      ++next;
    }
  }
  return std::nullopt;
}

RetainedRecordBatchReader consumer_reader(
    DirectPartitionKafkaConsumer& consumer) {
  return
      [&consumer](std::int64_t first, std::int64_t end, std::size_t capacity) {
        return consumer.read_retained_batch(first, end, capacity);
      };
}

}  // namespace

constexpr std::optional<PartitionReplayCoordinator::RecoveryRange>
PartitionReplayCoordinator::RecoveryRange::from_inclusive(
    RecordOffset first, RecordOffset last) noexcept {
  if (first.value < 0 || last.value < first.value ||
      last.value == std::numeric_limits<std::int64_t>::max()) {
    return std::nullopt;
  }
  return RecoveryRange{first, RecoveryNextOffset{last.value + 1}};
}

PartitionReplayCoordinator::RecoveryPreparation
PartitionReplayCoordinator::prepare_recovery(
    DirectPartitionKafkaConsumer& consumer,
    const PvcBaselineMetadataStore* baseline_store,
    bool allow_missing_baseline_store) const {
  if (baseline_store == nullptr && !allow_missing_baseline_store) {
    return NoReplay{};
  }
  const auto offsets = consumer.offsets();
  const auto baseline = baseline_store == nullptr
                            ? std::optional<PartitionBaselineMetadata>{}
                            : baseline_store->load();
  if (!offsets.committed_offset || *offsets.committed_offset <= 0) {
    return NoReplay{};
  }
  const RecoveryNextOffset committed{*offsets.committed_offset};
  const RecordOffset earliest{offsets.earliest_retained_offset};
  if (earliest.value < 0 || offsets.end_offset < earliest.value ||
      committed.value > offsets.end_offset) {
    return PreparationFailure{};
  }
  const auto reader = consumer_reader(consumer);
  const auto make_plan =
      [&](const PartitionBaselineMetadata& selected) -> RecoveryPreparation {
    if (!validate_recovery_baseline(selected, earliest.value,
                                    committed.value)) {
      return PreparationFailure{};
    }
    const auto range = RecoveryRange::from_inclusive(
        RecordOffset{selected.open_barrier_offset},
        RecordOffset{committed.value - 1});
    if (!range) {
      return PreparationFailure{};
    }
    return ReplayPlan{selected, earliest, *range};
  };
  if (allow_missing_baseline_store) {
    // Atomic publication pins one immutable Local session to offset zero.
    // Later identical Open Barrier deliveries are duplicates, not snapshots;
    // selecting the latest would silently discard prior resting orders.
    if (earliest.value != 0 ||
        (baseline && baseline->open_barrier_offset != 0)) {
      return PreparationFailure{};
    }
    const auto opening = reader(0, 1, 1);
    if (opening.size() != 1 || opening.front().offset != 0 ||
        !is_recovery_open_barrier(opening.front())) {
      return PreparationFailure{};
    }
    return make_plan(baseline.value_or(PartitionBaselineMetadata{
        assignment_, identity_, 0, committed.value - 1}));
  }
  if (baseline) {
    return make_plan(*baseline);
  }
  const RecordOffset committed_last{committed.value - 1};
  if (committed_last.value < earliest.value) {
    return PreparationFailure{};
  }
  const auto discovered = discover_retained_recovery_baseline(
      earliest.value, committed_last.value, reader);
  if (!discovered) {
    return PreparationFailure{};
  }
  return make_plan(*discovered);
}

PartitionReplayCoordinator::RecoveryExecution
PartitionReplayCoordinator::execute_recovery(
    DirectPartitionKafkaConsumer& consumer, const ReplayPlan& plan,
    const ThreadedRecoveryStep& execution_step) {
  const auto reader = consumer_reader(consumer);
  if (const auto failure = validate_replay(plan.baseline_, plan.earliest_,
                                           reader, &execution_step)) {
    return RecoveryStopped{*failure};
  }
  return replay_range(plan.range_, reader, &execution_step);
}

std::optional<PartitionReplayResult> PartitionReplayCoordinator::recovery_guard(
    const RetainedRecordBatchReader& reader,
    const ThreadedRecoveryStep* execution_step) {
  if (execution_step != nullptr && !*execution_step) {
    return fail_closed("MATCHING_REPLAY_EXECUTION_STEP_MISSING");
  }
  if (!ownership_permitted()) {
    return PartitionReplayResult::kOwnershipDenied;
  }
  if (!reader) {
    return fail_closed("MATCHING_REPLAY_READER_MISSING");
  }
  return std::nullopt;
}

std::optional<PartitionReplayResult>
PartitionReplayCoordinator::validate_replay(
    const PartitionBaselineMetadata& baseline, RecordOffset earliest,
    const RetainedRecordBatchReader& reader,
    const ThreadedRecoveryStep* execution_step) {
  if (const auto failure = recovery_guard(reader, execution_step)) {
    return failure;
  }
  if (state_ != PartitionSessionState::kAwaitingOpen ||
      active_command_.has_value() || baseline.assignment != assignment_ ||
      baseline.identity != identity_) {
    state_ = PartitionSessionState::kFailedClosed;
    failure_reason_ = "MATCHING_BASELINE_IDENTITY_MISMATCH";
    return PartitionReplayResult::kIdentityMismatch;
  }
  if (earliest.value < 0 || baseline.open_barrier_offset < earliest.value) {
    state_ = PartitionSessionState::kFailedClosed;
    failure_reason_ = "MATCHING_OPEN_BARRIER_NOT_RETAINED";
    return PartitionReplayResult::kMissingRetainedOpenBarrier;
  }
  if (!RecoveryRange::from_inclusive(RecordOffset{baseline.open_barrier_offset},
                                     RecordOffset{baseline.committed_offset})) {
    return fail_retention("MATCHING_REPLAY_RANGE_INVALID");
  }
  return std::nullopt;
}

PartitionReplayCoordinator::RecoveryExecution
PartitionReplayCoordinator::replay_range(
    const RecoveryRange& range, const RetainedRecordBatchReader& reader,
    const ThreadedRecoveryStep* execution_step) {
  expected_next_input_offset_ = range.first().value;
  publication_.reset_committed();
  const bool process_immediately = execution_step == nullptr;
  const auto stop = traverse_retained(
      range, publication_.input_capacity(), reader,
      [&](const AssignedCommandRecord& record)
          -> std::optional<PartitionReplayResult> {
        const auto result = ingest_internal(record, true, process_immediately);
        if (result != PartitionReplayResult::kAccepted &&
            result != PartitionReplayResult::kDuplicate) {
          return result;
        }
        if (result == PartitionReplayResult::kAccepted &&
            !process_immediately &&
            (*execution_step)() != ThreadedRecoveryStepResult::kCompleted) {
          record_runtime_failure("MATCHING_REPLAY_EXECUTION_STEP_FAILED");
          return PartitionReplayResult::kFailedClosed;
        }
        return std::nullopt;
      });
  if (stop) {
    if (const auto* result = std::get_if<PartitionReplayResult>(&*stop)) {
      return RecoveryStopped{*result};
    }
    if (std::get<TraversalFailure>(*stop) == TraversalFailure::kGap) {
      return RecoveryStopped{fail_retention("MATCHING_REPLAY_RETENTION_GAP")};
    }
    return RecoveryStopped{
        fail_closed("MATCHING_REPLAY_BATCH_CAPACITY_EXCEEDED")};
  }
  if (state_ == PartitionSessionState::kFailedClosed) {
    return RecoveryStopped{PartitionReplayResult::kFailedClosed};
  }
  const auto completion_last = range.last().value;
  if (publication_.highest_contiguous_completed_offset() != completion_last ||
      open_barrier_offset_ != range.first().value || active_command_) {
    return RecoveryStopped{fail_closed("MATCHING_REPLAY_INCOMPLETE")};
  }
  if (!publication_.restore_committed(completion_last)) {
    return RecoveryStopped{
        fail_closed("MATCHING_REPLAY_COMMIT_WATERMARK_INVALID")};
  }
  return Recovered{range.end()};
}

PartitionReplayResult PartitionReplayCoordinator::recovery_result(
    const RecoveryExecution& execution) noexcept {
  if (const auto* stopped = std::get_if<RecoveryStopped>(&execution)) {
    return stopped->result;
  }
  return PartitionReplayResult::kRecovered;
}

PartitionReplayResult PartitionReplayCoordinator::recover_baseline(
    const PartitionBaselineMetadata& baseline, RecordOffset earliest,
    const RetainedRecordBatchReader& reader,
    const ThreadedRecoveryStep* execution_step) {
  if (const auto failure =
          validate_replay(baseline, earliest, reader, execution_step)) {
    return *failure;
  }
  const auto range =
      RecoveryRange::from_inclusive(RecordOffset{baseline.open_barrier_offset},
                                    RecordOffset{baseline.committed_offset});
  if (!range.has_value()) {
    return fail_retention("MATCHING_REPLAY_RANGE_INVALID");
  }
  return recovery_result(replay_range(*range, reader, execution_step));
}

PartitionReplayCoordinator::ScanResult
PartitionReplayCoordinator::scan_recovery_baseline(
    const RecoveryRange& range, const RetainedRecordBatchReader& reader) const {
  std::optional<RecordOffset> open_offset;
  const auto stop =
      traverse_retained(range, publication_.input_capacity(), reader,
                        [&](const AssignedCommandRecord& record)
                            -> std::optional<PartitionReplayResult> {
                          if (is_recovery_open_barrier(record)) {
                            open_offset = RecordOffset{record.offset};
                          }
                          return std::nullopt;
                        });
  if (stop) {
    // The discovery visitor never stops traversal.
    return std::get<TraversalFailure>(*stop) == TraversalFailure::kGap
               ? ScanFailure::kGap
               : ScanFailure::kOversize;
  }
  if (!open_offset) {
    return ScanFailure::kMissingBarrier;
  }
  return PartitionBaselineMetadata{.assignment = assignment_,
                                   .identity = identity_,
                                   .open_barrier_offset = open_offset->value,
                                   .committed_offset = range.last().value};
}

PartitionReplayResult PartitionReplayCoordinator::recover_retained(
    RecordOffset earliest, RecordOffset last,
    const RetainedRecordBatchReader& reader) {
  if (const auto failure = recovery_guard(reader, nullptr)) {
    return *failure;
  }
  const auto range = RecoveryRange::from_inclusive(earliest, last);
  if (!range) {
    return fail_retention("MATCHING_RETENTION_RANGE_INVALID");
  }
  const auto scan = scan_recovery_baseline(*range, reader);
  if (const auto* failure = std::get_if<ScanFailure>(&scan)) {
    switch (*failure) {
      case ScanFailure::kGap:
        return fail_retention("MATCHING_REPLAY_RETENTION_GAP");
      case ScanFailure::kOversize:
        return fail_closed("MATCHING_REPLAY_BATCH_CAPACITY_EXCEEDED");
      case ScanFailure::kMissingBarrier:
        state_ = PartitionSessionState::kFailedClosed;
        failure_reason_ = "MATCHING_OPEN_BARRIER_NOT_RETAINED";
        return PartitionReplayResult::kMissingRetainedOpenBarrier;
    }
  }
  // Preserve the second guard after the potentially blocking scan.
  return recover_baseline(std::get<PartitionBaselineMetadata>(scan), earliest,
                          reader, nullptr);
}

PartitionReplayResult PartitionReplayCoordinator::recover(
    const PartitionBaselineMetadata& baseline,
    std::int64_t earliest_retained_offset,
    std::span<const AssignedCommandRecord> retained_records) {
  return recover(baseline, earliest_retained_offset,
                 span_batch_reader(retained_records));
}

PartitionReplayResult PartitionReplayCoordinator::recover(
    const PartitionBaselineMetadata& baseline,
    std::int64_t earliest_retained_offset,
    const RetainedRecordBatchReader& reader) {
  return recover_baseline(baseline, RecordOffset{earliest_retained_offset},
                          reader, nullptr);
}

PartitionReplayResult PartitionReplayCoordinator::recover_threaded(
    const PartitionBaselineMetadata& baseline,
    std::int64_t earliest_retained_offset,
    const RetainedRecordBatchReader& reader,
    const ThreadedRecoveryStep& execution_step) {
  return recover_baseline(baseline, RecordOffset{earliest_retained_offset},
                          reader, &execution_step);
}

PartitionReplayResult PartitionReplayCoordinator::recover_from_retained_records(
    std::int64_t earliest_retained_offset, std::int64_t committed_offset,
    std::span<const AssignedCommandRecord> retained_records) {
  return recover_from_retained_batches(earliest_retained_offset,
                                       committed_offset,
                                       span_batch_reader(retained_records));
}

PartitionReplayResult PartitionReplayCoordinator::recover_from_retained_batches(
    std::int64_t earliest_retained_offset, std::int64_t committed_offset,
    const RetainedRecordBatchReader& reader) {
  return recover_retained(RecordOffset{earliest_retained_offset},
                          RecordOffset{committed_offset}, reader);
}

bool PartitionReplayCoordinator::validate_recovery_baseline(
    const PartitionBaselineMetadata& baseline,
    std::int64_t earliest_retained_offset,
    std::int64_t committed_next_offset) const {
  return baseline.assignment == assignment_ && baseline.identity == identity_ &&
         earliest_retained_offset >= 0 &&
         baseline.open_barrier_offset >= earliest_retained_offset &&
         baseline.committed_offset >= baseline.open_barrier_offset &&
         baseline.committed_offset < committed_next_offset;
}

std::optional<PartitionBaselineMetadata>
PartitionReplayCoordinator::discover_retained_recovery_baseline(
    std::int64_t earliest_retained_offset, std::int64_t committed_offset,
    const RetainedRecordBatchReader& reader) const {
  if (!reader) {
    return std::nullopt;
  }
  const auto range = RecoveryRange::from_inclusive(
      RecordOffset{earliest_retained_offset}, RecordOffset{committed_offset});
  if (!range) {
    return std::nullopt;
  }
  auto scan = scan_recovery_baseline(*range, reader);
  if (auto* baseline = std::get_if<PartitionBaselineMetadata>(&scan)) {
    return std::move(*baseline);
  }
  return std::nullopt;
}

}  // namespace simplematch::matching
