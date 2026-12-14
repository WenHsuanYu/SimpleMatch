#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>

#include "simplematch/matching/core/deterministic_matching_core.hpp"
#include "simplematch/matching/runtime/input_offset_ledger.hpp"
#include "simplematch/matching/runtime/input_sequence.hpp"
#include "simplematch/matching/runtime/matching_event_encoder.hpp"
#include "simplematch/matching/runtime/matching_event_publisher.hpp"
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
  return pending_publications_.size() + count <= maximum_pending_publications_;
}

bool PartitionReplayCoordinator::PartitionPublicationLifecycle::
    publication_full() const noexcept {
  return pending_publications_.size() == maximum_pending_publications_;
}

bool PartitionReplayCoordinator::PartitionPublicationLifecycle::contains_input(
    std::int64_t offset) const {
  return pending_inputs_.contains(offset);
}

InputLedgerResult
PartitionReplayCoordinator::PartitionPublicationLifecycle::append_sequence(
    InputSequence sequence, std::int64_t offset) {
  return input_ledger_.append(sequence, offset);
}

void PartitionReplayCoordinator::PartitionPublicationLifecycle::track_input(
    std::int64_t offset, InputSequence sequence,
    const MatchingCommandContext& context, bool processed) {
  pending_inputs_.emplace(offset, std::make_unique<PendingInput>(PendingInput{
                                      .input_sequence = sequence,
                                      .context = context,
                                      .expected_output_count = 0,
                                      .acknowledged_output_indices = {},
                                      .processed = processed}));
}

void PartitionReplayCoordinator::PartitionPublicationLifecycle::seal_input(
    std::int64_t offset, std::size_t output_count) {
  const auto pending = pending_inputs_.find(offset);
  pending->second->expected_output_count = output_count;
  pending->second->processed = true;
}

PartitionReplayResult
PartitionReplayCoordinator::PartitionPublicationLifecycle::enqueue(
    PartitionReplayCoordinator& owner, const MatchingEventRecord& record) {
  if (next_publication_id_.value == std::numeric_limits<std::uint64_t>::max()) {
    return owner.fail_closed("MATCHING_PUBLICATION_ID_EXHAUSTED");
  }
  pending_publications_.push_back(PendingPublication{
      record, PublicationId{next_publication_id_.value++}});
  return PartitionReplayResult::kAccepted;
}

std::optional<std::int64_t>
PartitionReplayCoordinator::PartitionPublicationLifecycle::committed_offset()
    const noexcept {
  return committed_offset_;
}

std::optional<std::int64_t> PartitionReplayCoordinator::
    PartitionPublicationLifecycle::highest_contiguous_completed_offset() const {
  return input_ledger_.highest_contiguous_completed_offset();
}

std::size_t
PartitionReplayCoordinator::PartitionPublicationLifecycle::pending_input_count()
    const noexcept {
  return pending_inputs_.size();
}

std::size_t PartitionReplayCoordinator::PartitionPublicationLifecycle::
    pending_publication_count() const noexcept {
  return pending_publications_.size();
}

std::size_t PartitionReplayCoordinator::PartitionPublicationLifecycle::
    maximum_pending_publications() const noexcept {
  return maximum_pending_publications_;
}

void PartitionReplayCoordinator::PartitionPublicationLifecycle::
    reset_committed() noexcept {
  committed_offset_.reset();
}

bool PartitionReplayCoordinator::PartitionPublicationLifecycle::
    restore_committed(std::int64_t last_offset) {
  committed_offset_ = last_offset;
  return input_ledger_.acknowledge_commit(last_offset + 1);
}

std::optional<
    PartitionReplayCoordinator::PartitionPublicationLifecycle::PublicationOffer>
PartitionReplayCoordinator::PartitionPublicationLifecycle::next_publication(
    const PartitionReplayCoordinator& owner) const {
  if (owner.state_ == PartitionSessionState::kFailedClosed ||
      !owner.ownership_permitted()) {
    return std::nullopt;
  }
  if (retry_publication_id_.has_value()) {
    const auto retry = std::ranges::find_if(
        pending_publications_, [this](const PendingPublication& publication) {
          const auto pending =
              pending_inputs_.find(publication.record.source_input_offset);
          return publication.publication_id == *retry_publication_id_ &&
                 pending != pending_inputs_.end() && pending->second->processed;
        });
    if (retry == pending_publications_.end() ||
        retry->state != PublicationState::kPending) {
      return std::nullopt;
    }
    return PublicationOffer{retry->record, retry->publication_id};
  }
  const auto next = std::ranges::find_if(
      pending_publications_, [this](const PendingPublication& publication) {
        const auto pending =
            pending_inputs_.find(publication.record.source_input_offset);
        return publication.state == PublicationState::kPending &&
               pending != pending_inputs_.end() && pending->second->processed;
      });
  if (next == pending_publications_.end()) {
    return std::nullopt;
  }
  return PublicationOffer{next->record, next->publication_id};
}

bool PartitionReplayCoordinator::PartitionPublicationLifecycle::
    publication_retry_pending() const noexcept {
  return retry_publication_id_.has_value();
}

std::optional<
    PartitionReplayCoordinator::PartitionPublicationLifecycle::PublicationId>
PartitionReplayCoordinator::PartitionPublicationLifecycle::publication_id_for(
    std::int64_t input_offset, std::int32_t output_index) const {
  const auto publication = std::ranges::find_if(
      pending_publications_,
      [input_offset, output_index](const PendingPublication& candidate) {
        return candidate.record.source_input_offset == input_offset &&
               candidate.record.output_index == output_index;
      });
  if (publication == pending_publications_.end() ||
      publication->state == PublicationState::kAcknowledged) {
    return std::nullopt;
  }
  return publication->publication_id;
}

PartitionReplayResult PartitionReplayCoordinator::
    PartitionPublicationLifecycle::mark_publication_submitted(
        PartitionReplayCoordinator& owner, std::int64_t input_offset,
        std::int32_t output_index, PublicationId publication_id) {
  if (owner.state_ == PartitionSessionState::kFailedClosed) {
    return PartitionReplayResult::kFailedClosed;
  }
  if (!owner.ownership_permitted()) {
    return PartitionReplayResult::kOwnershipDenied;
  }
  const auto publication = std::ranges::find_if(
      pending_publications_,
      [input_offset, output_index](const PendingPublication& candidate) {
        return candidate.record.source_input_offset == input_offset &&
               candidate.record.output_index == output_index;
      });
  if (publication == pending_publications_.end() ||
      publication->state == PublicationState::kAcknowledged ||
      publication->publication_id != publication_id) {
    return owner.fail_closed("MATCHING_PUBLICATION_SUBMISSION_UNKNOWN");
  }
  if (publication->state == PublicationState::kSubmitted) {
    return PartitionReplayResult::kDuplicate;
  }
  publication->state = PublicationState::kSubmitted;
  return PartitionReplayResult::kAccepted;
}

PartitionReplayResult PartitionReplayCoordinator::
    PartitionPublicationLifecycle::acknowledge_published(
        PartitionReplayCoordinator& owner, std::int64_t input_offset,
        std::int32_t output_index) {
  if (owner.state_ == PartitionSessionState::kFailedClosed) {
    return PartitionReplayResult::kFailedClosed;
  }
  if (!owner.ownership_permitted()) {
    return PartitionReplayResult::kOwnershipDenied;
  }
  const auto publication = std::ranges::find_if(
      pending_publications_,
      [input_offset, output_index](const PendingPublication& candidate) {
        return candidate.record.source_input_offset == input_offset &&
               candidate.record.output_index == output_index;
      });
  if (publication == pending_publications_.end()) {
    return PartitionReplayResult::kDuplicate;
  }
  if (publication->state == PublicationState::kAcknowledged) {
    return PartitionReplayResult::kDuplicate;
  }
  publication->state = PublicationState::kSubmitted;
  return acknowledge_publication(owner, *publication);
}

PartitionReplayResult PartitionReplayCoordinator::
    PartitionPublicationLifecycle::acknowledge_published(
        PartitionReplayCoordinator& owner, PublicationId publication_id,
        MatchingPublicationDelivery delivery) {
  if (owner.state_ == PartitionSessionState::kFailedClosed) {
    return PartitionReplayResult::kFailedClosed;
  }
  if (!owner.ownership_permitted()) {
    return PartitionReplayResult::kOwnershipDenied;
  }
  const auto publication = std::ranges::find_if(
      pending_publications_,
      [publication_id](const PendingPublication& candidate) {
        return candidate.publication_id == publication_id;
      });
  if (publication == pending_publications_.end() ||
      publication->state == PublicationState::kAcknowledged) {
    return PartitionReplayResult::kDuplicate;
  }
  if (publication->state != PublicationState::kSubmitted) {
    return owner.fail_closed("MATCHING_PUBLICATION_ACK_BEFORE_SUBMISSION");
  }
  if (delivery == MatchingPublicationDelivery::kNotPersisted ||
      delivery == MatchingPublicationDelivery::kPossiblyPersisted) {
    if (retry_publication_id_.has_value() &&
        *retry_publication_id_ != publication_id) {
      return owner.fail_closed(
          "MATCHING_MULTIPLE_PUBLICATION_RETRIES_REQUIRED");
    }
    retry_publication_id_ = publication_id;
    publication->state = PublicationState::kPending;
    return PartitionReplayResult::kOutputBackpressured;
  }
  if (delivery == MatchingPublicationDelivery::kFatal) {
    return owner.fail_closed("MATCHING_PUBLICATION_FATAL_FAILURE");
  }
  return acknowledge_publication(owner, *publication);
}

PartitionReplayResult PartitionReplayCoordinator::
    PartitionPublicationLifecycle::acknowledge_publication(
        PartitionReplayCoordinator& owner, PendingPublication& publication) {
  const auto input_offset = publication.record.source_input_offset;
  const auto publication_id = publication.publication_id;
  const auto pending = pending_inputs_.find(input_offset);
  if (pending == pending_inputs_.end() || !pending->second->processed) {
    return owner.fail_closed("MATCHING_PUBLICATION_INPUT_MISSING");
  }
  publication.state = PublicationState::kAcknowledged;
  if (!pending->second->acknowledged_output_indices
           .insert(publication.record.output_index)
           .second) {
    return PartitionReplayResult::kDuplicate;
  }
  const bool all_outputs_acknowledged =
      pending->second->acknowledged_output_indices.size() ==
      pending->second->expected_output_count;
  const auto completed_input_offset = publication.record.source_input_offset;
  while (!pending_publications_.empty() &&
         pending_publications_.front().state ==
             PublicationState::kAcknowledged) {
    pending_publications_.pop_front();
  }
  if (all_outputs_acknowledged) {
    mark_completed(owner, completed_input_offset);
  }
  if (retry_publication_id_ == publication_id) {
    retry_publication_id_.reset();
  }
  return PartitionReplayResult::kAccepted;
}

std::optional<
    PartitionReplayCoordinator::PartitionPublicationLifecycle::KafkaNextOffset>
PartitionReplayCoordinator::PartitionPublicationLifecycle::next_commit_offset(
    const PartitionReplayCoordinator& owner) const {
  if (owner.state_ == PartitionSessionState::kFailedClosed ||
      !owner.ownership_permitted()) {
    return std::nullopt;
  }
  const auto next = input_ledger_.next_commit_offset();
  return next.has_value() ? std::optional{KafkaNextOffset{*next}}
                          : std::nullopt;
}

std::optional<PartitionReplayCoordinator::AtomicCommandBatch>
PartitionReplayCoordinator::PartitionPublicationLifecycle::sealed_atomic_command(
    const PartitionReplayCoordinator& owner) const {
  if (!owner.ownership_permitted() ||
      owner.state_ == PartitionSessionState::kFailedClosed ||
      owner.active_command_ || pending_inputs_.size() != 1) {
    return std::nullopt;
  }
  const auto& [offset, input] = *pending_inputs_.begin();
  if (!input->processed) {
    return std::nullopt;
  }
  AtomicCommandBatch batch{offset, {}};
  batch.outputs.reserve(input->expected_output_count);
  for (const auto& publication : pending_publications_) {
    if (publication.record.source_input_offset != offset ||
        publication.state != PublicationState::kPending ||
        !std::cmp_equal(publication.record.output_index, batch.outputs.size())) {
      return std::nullopt;
    }
    batch.outputs.push_back(publication.record);
  }
  if (batch.outputs.size() != input->expected_output_count) {
    return std::nullopt;
  }
  return batch;
}

bool PartitionReplayCoordinator::PartitionPublicationLifecycle::acknowledge_atomic_batch(
    PartitionReplayCoordinator& owner, std::int64_t source_offset) {
  if (!owner.ownership_permitted() || owner.active_command_ ||
      owner.state_ == PartitionSessionState::kFailedClosed || pending_inputs_.size() != 1) {
    return false;
  }
  const auto pending = pending_inputs_.find(source_offset);
  if (pending == pending_inputs_.end() || !pending->second->processed ||
      pending->second->expected_output_count != pending_publications_.size()) {
    return false;
  }
  std::size_t expected_index = 0;
  for (const auto& publication : pending_publications_) {
    if (publication.state != PublicationState::kPending ||
        publication.record.source_input_offset != source_offset ||
        !std::cmp_equal(publication.record.output_index, expected_index++)) {
      return false;
    }
  }
  pending_publications_.clear();
  mark_completed(owner, source_offset);
  return owner.state_ != PartitionSessionState::kFailedClosed;
}

bool PartitionReplayCoordinator::PartitionPublicationLifecycle::
    acknowledge_commit(PartitionReplayCoordinator& owner,
                       KafkaNextOffset next_offset) {
  if (owner.state_ == PartitionSessionState::kFailedClosed ||
      !input_ledger_.acknowledge_commit(next_offset.value)) {
    return false;
  }
  committed_offset_ = next_offset.value - 1;
  return true;
}

void PartitionReplayCoordinator::PartitionPublicationLifecycle::mark_completed(
    PartitionReplayCoordinator& owner, std::int64_t input_offset) {
  const auto pending = pending_inputs_.find(input_offset);
  if (pending == pending_inputs_.end()) {
    owner.state_ = PartitionSessionState::kFailedClosed;
    owner.failure_reason_ = "MATCHING_COMPLETION_INPUT_MISSING";
    return;
  }
  pending->second->processed = true;
  const auto result = input_ledger_.complete(pending->second->input_sequence);
  if (result != InputLedgerResult::kAccepted &&
      result != InputLedgerResult::kDuplicate) {
    owner.state_ = PartitionSessionState::kFailedClosed;
    owner.failure_reason_ = "MATCHING_INPUT_LEDGER_COMPLETION_FAILED";
    return;
  }
  release_completed_inputs();
}

void PartitionReplayCoordinator::PartitionPublicationLifecycle::
    release_completed_inputs() {
  const auto highest = input_ledger_.highest_contiguous_completed_sequence();
  if (!highest.has_value()) {
    return;
  }
  for (auto pending = pending_inputs_.begin();
       pending != pending_inputs_.end();) {
    if (pending->second->input_sequence <= *highest) {
      pending = pending_inputs_.erase(pending);
    } else {
      ++pending;
    }
  }
}

PartitionReplayCoordinator::PublicationProgress
PartitionReplayCoordinator::progress_publications(
    MatchingEventPublisher& publisher, MatchingRuntimeSupervisor& supervisor) {
  return publication_.progress(*this, publisher, supervisor);
}

bool PartitionReplayCoordinator::commit_completed(
    DirectPartitionKafkaConsumer& consumer,
    MatchingRuntimeSupervisor& supervisor) {
  return publication_.commit(*this, consumer, supervisor);
}

bool PartitionReplayCoordinator::commit_completed(
    DirectPartitionKafkaConsumer& consumer) {
  return publication_.commit(*this, consumer);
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

PartitionReplayCoordinator::PublicationProgress
PartitionReplayCoordinator::PartitionPublicationLifecycle::progress(
    PartitionReplayCoordinator& owner, MatchingEventPublisher& publisher,
    MatchingRuntimeSupervisor& supervisor) {
  if (!publish_pending_events(owner, publisher, supervisor)) {
    return PublicationProgress::kUnavailable;
  }
  return publication_retry_pending() ? PublicationProgress::kRetryPending
                                     : PublicationProgress::kReady;
}

bool PartitionReplayCoordinator::PartitionPublicationLifecycle::commit(
    PartitionReplayCoordinator& owner, DirectPartitionKafkaConsumer& consumer) {
  if (!owner.ownership_permitted()) {
    return false;
  }
  const auto next_offset = next_commit_offset(owner);
  if (!next_offset.has_value()) {
    return false;
  }
  consumer.commit_synchronously(next_offset->value);
  return acknowledge_commit(owner, *next_offset);
}

bool PartitionReplayCoordinator::PartitionPublicationLifecycle::commit(
    PartitionReplayCoordinator& owner, DirectPartitionKafkaConsumer& consumer,
    MatchingRuntimeSupervisor& supervisor) {
  auto effect = supervisor.try_begin_external_effect();
  if (!effect.has_value()) {
    return false;
  }
  // No candidate is not a failed Driver step. A broker exception propagates;
  // the permit releases during unwinding, and the local watermark stays put.
  static_cast<void>(commit(owner, consumer));
  effect.reset();
  return !owner.synchronize_supervisor_failure(supervisor);
}

bool PartitionReplayCoordinator::PartitionPublicationLifecycle::
    publish_pending_events(PartitionReplayCoordinator& owner,
                           MatchingEventPublisher& publisher,
                           MatchingRuntimeSupervisor& supervisor) {
  if (publisher.supports_async()) {
    return service_async_publications(owner, publisher, supervisor) &&
           submit_async_publications(owner, publisher, supervisor);
  }
  // Keep an owning record snapshot across the external adapter call.
  while (const auto publication = next_publication(owner)) {
    auto effect = supervisor.try_begin_external_effect();
    if (!effect.has_value()) {
      return false;
    }
    const bool persisted = publisher.publish(publication->record);
    effect.reset();
    if (owner.synchronize_supervisor_failure(supervisor) || !persisted) {
      return false;
    }
    const auto result =
        acknowledge_published(owner, publication->record.source_input_offset,
                              publication->record.output_index);
    if (result == PartitionReplayResult::kOwnershipDenied ||
        result == PartitionReplayResult::kFailedClosed ||
        result == PartitionReplayResult::kOutputBackpressured) {
      return false;
    }
  }
  return !owner.synchronize_supervisor_failure(supervisor);
}

bool PartitionReplayCoordinator::PartitionPublicationLifecycle::
    service_async_publications(PartitionReplayCoordinator& owner,
                               MatchingEventPublisher& publisher,
                               MatchingRuntimeSupervisor& supervisor) {
  if (owner.synchronize_supervisor_failure(supervisor)) {
    return false;
  }
  publisher.service();
  if (owner.synchronize_supervisor_failure(supervisor)) {
    return false;
  }
  while (const auto completion = publisher.next_completion()) {
    const auto result = acknowledge_published(
        owner, PublicationId{completion->publication_id}, completion->delivery);
    if (result == PartitionReplayResult::kFailedClosed ||
        result == PartitionReplayResult::kOwnershipDenied) {
      return false;
    }
  }
  return true;
}

bool PartitionReplayCoordinator::PartitionPublicationLifecycle::
    submit_async_publications(PartitionReplayCoordinator& owner,
                              MatchingEventPublisher& publisher,
                              MatchingRuntimeSupervisor& supervisor) {
  // Keep an owning record snapshot across the external adapter call.
  while (const auto publication = next_publication(owner)) {
    auto effect = supervisor.try_begin_external_effect();
    if (!effect.has_value()) {
      return false;
    }
    const auto submission =
        publisher.submit_async(publication->record, publication->id.value);
    effect.reset();
    if (submission == MatchingPublicationSubmitResult::kFailedClosed) {
      supervisor.fail_closed("MATCHING_PUBLICATION_SUBMIT_FATAL");
      return false;
    }
    if (owner.synchronize_supervisor_failure(supervisor)) {
      return false;
    }
    if (submission != MatchingPublicationSubmitResult::kSubmitted) {
      return false;
    }
    const auto marked = mark_publication_submitted(
        owner, publication->record.source_input_offset,
        publication->record.output_index, publication->id);
    if (marked == PartitionReplayResult::kFailedClosed ||
        marked == PartitionReplayResult::kOwnershipDenied) {
      return false;
    }
  }
  return !owner.synchronize_supervisor_failure(supervisor);
}

}  // namespace simplematch::matching
