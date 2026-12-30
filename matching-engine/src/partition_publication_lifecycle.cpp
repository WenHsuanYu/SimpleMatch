#include <cstddef>
#include <cstdint>
#include <optional>
#include <utility>

#include "simplematch/matching/core/deterministic_matching_core.hpp"
#include "simplematch/matching/runtime/input_offset_ledger.hpp"
#include "simplematch/matching/runtime/input_sequence.hpp"
#include "simplematch/matching/runtime/matching_event_encoder.hpp"
#include "simplematch/matching/runtime/matching_runtime_supervisor.hpp"
#include "simplematch/matching/runtime/partition_replay_coordinator.hpp"

namespace simplematch::matching {

PartitionReplayCoordinator::PartitionPublicationLifecycle::
    PartitionPublicationLifecycle(std::size_t input_capacity,
                                  std::size_t maximum_pending_publications)
    : input_ledger_(input_capacity),
      maximum_pending_publications_(maximum_pending_publications) {}

std::size_t
PartitionReplayCoordinator::PartitionPublicationLifecycle::input_capacity()
    const noexcept {
  return input_ledger_.capacity();
}

bool PartitionReplayCoordinator::PartitionPublicationLifecycle::
    has_input_capacity() const noexcept {
  return input_ledger_.pending_count() != input_ledger_.capacity();
}

bool PartitionReplayCoordinator::PartitionPublicationLifecycle::
    can_reserve_outputs(std::size_t count) const noexcept {
  return count <= maximum_pending_publications_ - pending_publications_.size();
}

bool PartitionReplayCoordinator::PartitionPublicationLifecycle::
    publication_full() const noexcept {
  return pending_publications_.size() == maximum_pending_publications_;
}

bool PartitionReplayCoordinator::PartitionPublicationLifecycle::contains_input(
    std::int64_t offset) const {
  return pending_input_ && pending_input_->offset == offset;
}

InputLedgerResult
PartitionReplayCoordinator::PartitionPublicationLifecycle::append_sequence(
    InputSequence sequence, std::int64_t offset) {
  return input_ledger_.append(sequence, offset);
}

void PartitionReplayCoordinator::PartitionPublicationLifecycle::track_input(
    std::int64_t offset, InputSequence sequence, bool processed) {
  pending_input_.emplace(PendingInput{
      .offset = offset, .input_sequence = sequence,
      .expected_output_count = 0, .processed = processed});
}

bool PartitionReplayCoordinator::PartitionPublicationLifecycle::seal_input(
    std::int64_t offset, std::size_t output_count) {
  if (!pending_input_ || pending_input_->offset != offset) {
    return false;
  }
  pending_input_->expected_output_count = output_count;
  pending_input_->processed = true;
  return true;
}

void PartitionReplayCoordinator::PartitionPublicationLifecycle::enqueue(
    const MatchingEventRecord& record) {
  pending_publications_.push_back(record);
}

std::optional<std::int64_t> PartitionReplayCoordinator::
    PartitionPublicationLifecycle::highest_contiguous_completed_offset() const {
  return input_ledger_.highest_contiguous_completed_offset();
}

std::size_t
PartitionReplayCoordinator::PartitionPublicationLifecycle::pending_input_count()
    const noexcept {
  return pending_input_ ? 1U : 0U;
}

std::size_t PartitionReplayCoordinator::PartitionPublicationLifecycle::
    pending_publication_count() const noexcept {
  return pending_publications_.size();
}

std::size_t PartitionReplayCoordinator::PartitionPublicationLifecycle::
    maximum_pending_publications() const noexcept {
  return maximum_pending_publications_;
}

bool PartitionReplayCoordinator::PartitionPublicationLifecycle::
    restore_committed(std::int64_t last_offset) {
  return input_ledger_.acknowledge_commit(last_offset + 1);
}

std::optional<std::int64_t>
PartitionReplayCoordinator::PartitionPublicationLifecycle::next_commit_offset(
    const PartitionReplayCoordinator& owner) const {
  if (owner.state_ == PartitionSessionState::kFailedClosed) {
    return std::nullopt;
  }
  return input_ledger_.next_commit_offset();
}

std::optional<PartitionReplayCoordinator::AtomicCommandBatch>
PartitionReplayCoordinator::PartitionPublicationLifecycle::sealed_atomic_command(
    const PartitionReplayCoordinator& owner) const {
  if (owner.state_ == PartitionSessionState::kFailedClosed ||
      owner.active_command_ || !pending_input_ || !pending_input_->processed) {
    return std::nullopt;
  }
  const auto& input = *pending_input_;
  const auto offset = input.offset;
  AtomicCommandBatch batch{offset, {}};
  batch.outputs.reserve(input.expected_output_count);
  for (const auto& publication : pending_publications_) {
    if (publication.source_input_offset != offset ||
        !std::cmp_equal(publication.output_index, batch.outputs.size())) {
      return std::nullopt;
    }
    batch.outputs.push_back(publication);
  }
  if (batch.outputs.size() != input.expected_output_count) {
    return std::nullopt;
  }
  return batch;
}

bool PartitionReplayCoordinator::PartitionPublicationLifecycle::acknowledge_atomic_batch(
    PartitionReplayCoordinator& owner, std::int64_t source_offset) {
  if (owner.active_command_ ||
      owner.state_ == PartitionSessionState::kFailedClosed || !pending_input_) {
    return false;
  }
  if (pending_input_->offset != source_offset || !pending_input_->processed ||
      pending_input_->expected_output_count != pending_publications_.size()) {
    return false;
  }
  std::size_t expected_index = 0;
  for (const auto& publication : pending_publications_) {
    if (publication.source_input_offset != source_offset ||
        !std::cmp_equal(publication.output_index, expected_index++)) {
      return false;
    }
  }
  pending_publications_.clear();
  mark_completed(owner, source_offset);
  return owner.state_ != PartitionSessionState::kFailedClosed &&
         restore_committed(source_offset);
}

void PartitionReplayCoordinator::PartitionPublicationLifecycle::mark_completed(
    PartitionReplayCoordinator& owner, std::int64_t input_offset) {
  if (!pending_input_ || pending_input_->offset != input_offset) {
    owner.state_ = PartitionSessionState::kFailedClosed;
    owner.failure_reason_ = "MATCHING_COMPLETION_INPUT_MISSING";
    return;
  }
  pending_input_->processed = true;
  const auto result = input_ledger_.complete(pending_input_->input_sequence);
  if (result != InputLedgerResult::kAccepted &&
      result != InputLedgerResult::kDuplicate) {
    owner.state_ = PartitionSessionState::kFailedClosed;
    owner.failure_reason_ = "MATCHING_INPUT_LEDGER_COMPLETION_FAILED";
    return;
  }
  const auto highest = input_ledger_.highest_contiguous_completed_sequence();
  if (highest && pending_input_->input_sequence <= *highest) {
    pending_input_.reset();
  }
}

bool PartitionReplayCoordinator::synchronize_supervisor_failure(
    MatchingRuntimeSupervisor& supervisor) {
  const auto state = supervisor.state();
  if (state != MatchingRuntimeSupervisorState::kFailing &&
      state != MatchingRuntimeSupervisorState::kFailedClosed) {
    return false;
  }
  record_runtime_failure(supervisor.failure_reason());
  return true;
}

}  // namespace simplematch::matching
