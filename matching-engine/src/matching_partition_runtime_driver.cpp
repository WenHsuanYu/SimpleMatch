#include "simplematch/matching/runtime/matching_partition_runtime_driver.hpp"

#include <algorithm>
#include <chrono>
#include <limits>
#include <memory>
#include <thread>
#include <utility>
#include <variant>

#include "simplematch/matching/runtime/matching_event_publisher.hpp"
#include "simplematch/matching/runtime/matching_runtime_supervisor.hpp"
#include "simplematch/matching/runtime/partition_replay_coordinator.hpp"

namespace simplematch::matching {
namespace {
constexpr auto kDestructorShutdownDeadline = std::chrono::seconds(5);
}  // namespace

MatchingPartitionRuntimeDriver::MatchingPartitionRuntimeDriver(
    DirectPartitionKafkaConsumer &consumer,
    PartitionReplayCoordinator &coordinator,
    MatchingEventPublisher &publisher,
    std::unique_ptr<RuntimeCpuAffinity> cpu_affinity,
    RuntimeSupervisorOptions supervisor_options)
    : consumer_(consumer),
      input_driver_(consumer, coordinator),
      coordinator_(coordinator),
      publisher_(&publisher),
      cpu_affinity_(cpu_affinity == nullptr
                        ? std::make_unique<NoopRuntimeCpuAffinity>()
                        : std::move(cpu_affinity)),
      supervisor_options_(std::move(supervisor_options)) {}

MatchingPartitionRuntimeDriver::MatchingPartitionRuntimeDriver(
    DirectPartitionKafkaConsumer &consumer,
    PartitionReplayCoordinator &coordinator,
    AtomicCommandPublisher &publisher,
    std::unique_ptr<RuntimeCpuAffinity> cpu_affinity,
    RuntimeSupervisorOptions supervisor_options)
    : consumer_(consumer), input_driver_(consumer, coordinator), coordinator_(coordinator),
      atomic_publisher_(&publisher),
      cpu_affinity_(cpu_affinity == nullptr
                        ? std::make_unique<NoopRuntimeCpuAffinity>()
                        : std::move(cpu_affinity)),
      supervisor_options_(std::move(supervisor_options)) {}

MatchingPartitionRuntimeDriver::~MatchingPartitionRuntimeDriver() {
  if (atomic_publisher_ != nullptr) {
    atomic_publisher_->revoke_runtime_permission();
  }
  if (supervisor_ != nullptr) {
    supervisor_->shutdown(kDestructorShutdownDeadline);
  }
}

bool MatchingPartitionRuntimeDriver::start(const PvcBaselineMetadataStore *baseline_store) {
  if (!input_driver_.start()) {
    return false;
  }
  supervisor_ = std::make_unique<MatchingRuntimeSupervisor>(
      coordinator_.runtime(),
      coordinator_.ownership_permit(),
      std::move(cpu_affinity_),
      supervisor_options_);
  if (!supervisor_->start()) {
    return false;
  }
  if (atomic_publisher_ != nullptr) {
    atomic_publisher_->set_runtime_permitted([this] {
      const auto state = supervisor_->state();
      return (state == MatchingRuntimeSupervisorState::kParked ||
              state == MatchingRuntimeSupervisorState::kRunning ||
              state == MatchingRuntimeSupervisorState::kBackpressured) &&
             coordinator_.ownership_permitted();
    });
    constexpr auto initialization_budget = std::chrono::seconds(60);
    if (!atomic_publisher_->initialize(std::chrono::steady_clock::now() +
                                       initialization_budget) || supervisor_failed() ||
        !coordinator_.ownership_permitted()) {
      supervisor_->fail_closed("MATCHING_TRANSACTION_INITIALIZATION_FAILED");
      return false;
    }
    const auto stable = consumer_.offsets();
    const auto next = stable.committed_offset.value_or(0);
    if (stable.earliest_retained_offset != 0 || next < 0 ||
        next > stable.end_offset) {
      supervisor_->fail_closed("MATCHING_TRANSACTION_SOURCE_BOUNDARY_INVALID");
      return false;
    }
    atomic_next_offset_ = next;
  }
  const auto prepared =
      coordinator_.prepare_recovery(consumer_, baseline_store,
                                    atomic_publisher_ != nullptr);
  if (std::holds_alternative<PartitionReplayCoordinator::PreparationFailure>(
          prepared)) {
    supervisor_->fail_closed("MATCHING_STARTUP_RECOVERY_PREFLIGHT_FAILED");
    return false;
  }
  if (!supervisor_->release_startup()) {
    return false;
  }
  if (const auto* plan =
          std::get_if<PartitionReplayCoordinator::ReplayPlan>(&prepared)) {
    const ThreadedRecoveryStep execution_step = [this] {
      return drain_threaded_output_until_complete()
                 ? ThreadedRecoveryStepResult::kCompleted
                 : ThreadedRecoveryStepResult::kStopped;
    };
    const auto execution =
        coordinator_.execute_recovery(consumer_, *plan, execution_step);
    const auto* recovered =
        std::get_if<PartitionReplayCoordinator::Recovered>(&execution);
    if (recovered == nullptr) {
      supervisor_->fail_closed("MATCHING_STARTUP_REPLAY_FAILED");
      return false;
    }
    consumer_.seek(recovered->next.value);
    if (atomic_publisher_ != nullptr && recovered->next.value != *atomic_next_offset_) {
      supervisor_->fail_closed("MATCHING_TRANSACTION_REPLAY_BOUNDARY_CHANGED");
      return false;
    }
  } else if (atomic_publisher_ != nullptr) {
    if (*atomic_next_offset_ != 0 ||
        (baseline_store != nullptr && baseline_store->load().has_value())) {
      supervisor_->fail_closed("MATCHING_TRANSACTION_COMMITTED_HISTORY_MISSING");
      return false;
    }
    consumer_.seek(0);
  }
  if (atomic_publisher_ != nullptr) {
    const auto current = consumer_.offsets();
    if (current.earliest_retained_offset != 0 ||
        current.committed_offset.value_or(0) != *atomic_next_offset_ ||
        current.end_offset < *atomic_next_offset_ ||
        supervisor_failed() || !coordinator_.ownership_permitted()) {
      supervisor_->fail_closed("MATCHING_TRANSACTION_RECOVERY_BOUNDARY_CHANGED");
      return false;
    }
    coordinator_.enable_atomic_publication();
  }
  return true;
}

MatchingPartitionDriverStep MatchingPartitionRuntimeDriver::run_once() {
  return atomic_publisher_ != nullptr ? run_atomic_once() : run_threaded_once();
}

bool MatchingPartitionRuntimeDriver::shutdown(std::chrono::milliseconds deadline) {
  return shutdown_impl(deadline, false);
}

bool MatchingPartitionRuntimeDriver::shutdown_for_handover(
    std::chrono::milliseconds deadline) {
  return shutdown_impl(deadline, true);
}

bool MatchingPartitionRuntimeDriver::shutdown_impl(
    std::chrono::milliseconds deadline, bool commit_final_offset) {
  if (atomic_publisher_ != nullptr) {
    return shutdown_atomic(deadline);
  }
  if (supervisor_ == nullptr) {
    return !commit_final_offset;
  }
  const auto end = std::chrono::steady_clock::now() + deadline;
  bool drain_failed = false;
  // An accepted command can still be in the writer or awaiting its EOI even
  // when no publication has been registered with the coordinator.
  while (std::chrono::steady_clock::now() < end) {
    const auto status = coordinator_.status();
    if (status.state == PartitionSessionState::kFailedClosed ||
        !coordinator_.ownership_permitted() || supervisor_failed()) {
      drain_failed = true;
      break;
    }
    if (status.pending_input_count == 0 &&
        status.pending_publication_count == 0) {
      break;
    }
    const auto result = coordinator_.drain_threaded_outputs();
    if (result == PartitionReplayResult::kOwnershipDenied ||
        result == PartitionReplayResult::kFailedClosed ||
        result == PartitionReplayResult::kIdentityMismatch ||
        result == PartitionReplayResult::kMissingRetainedOpenBarrier ||
        result == PartitionReplayResult::kRetentionInsufficient) {
      drain_failed = true;
      break;
    }
    if (coordinator_.progress_publications(*publisher_, *supervisor_) ==
            PartitionReplayCoordinator::PublicationProgress::kUnavailable &&
        (coordinator_.status().state == PartitionSessionState::kFailedClosed ||
         !coordinator_.ownership_permitted() || supervisor_failed())) {
      drain_failed = true;
      break;
    }
    // A transient broker rejection or an in-flight ACK is not a terminal
    // failure. Bound the non-hot-path wait by the same shutdown deadline.
    const auto now = std::chrono::steady_clock::now();
    if (now < end) {
      std::this_thread::sleep_for(std::min(
          end - now,
          std::chrono::duration_cast<std::chrono::steady_clock::duration>(
              std::chrono::milliseconds{1})));
    }
  }
  // The Supervisor's external-effect guard rejects commits once shutdown
  // transitions to Quiescing. A controlled handover must commit before that
  // transition, after every accepted publication is acknowledged.
  if (commit_final_offset && !drain_failed &&
      !commit_final_offset_for_handover(end)) {
    drain_failed = true;
  }
  const auto now = std::chrono::steady_clock::now();
  const auto remaining = now < end
                             ? std::chrono::duration_cast<std::chrono::milliseconds>(end - now)
                             : std::chrono::milliseconds::zero();
  supervisor_->shutdown(remaining);
  const bool failed = supervisor_failed();
  const auto status = coordinator_.status();
  return !drain_failed && !failed &&
         status.state != PartitionSessionState::kFailedClosed &&
         coordinator_.ownership_permitted() &&
         status.pending_input_count == 0 &&
         status.pending_publication_count == 0 &&
         (!commit_final_offset || !coordinator_.next_commit_offset().has_value()) &&
         supervisor_->state() == MatchingRuntimeSupervisorState::kStopped;
}

bool MatchingPartitionRuntimeDriver::commit_final_offset_for_handover(
    std::chrono::steady_clock::time_point deadline) {
  const auto status = coordinator_.status();
  if (status.pending_input_count != 0 || status.pending_publication_count != 0 ||
      std::chrono::steady_clock::now() >= deadline) {
    return false;
  }
  try {
    if (coordinator_.next_commit_offset().has_value() &&
        !coordinator_.commit_completed(consumer_, *supervisor_)) {
      return false;
    }
    return !coordinator_.next_commit_offset().has_value();
  } catch (...) {
    // A lost commit acknowledgement may have reached Kafka. Never certify
    // handover or retry it without a separate authoritative observation.
    return false;
  }
}

bool MatchingPartitionRuntimeDriver::commit_atomic_batch(
    const PartitionReplayCoordinator::AtomicCommandBatch& batch,
    std::chrono::steady_clock::time_point deadline) {
  if (!atomic_next_offset_ || batch.source_offset != *atomic_next_offset_ ||
      *atomic_next_offset_ == std::numeric_limits<std::int64_t>::max()) {
    supervisor_->fail_closed("MATCHING_TRANSACTION_SOURCE_SEQUENCE_INVALID");
    return false;
  }
  auto admission = supervisor_->try_begin_external_effect();
  if (!admission) {
    supervisor_->fail_closed("MATCHING_TRANSACTION_ADMISSION_DENIED");
    return false;
  }
  try {
    if (!atomic_publisher_->publish_command(batch.source_offset, batch.outputs, deadline) ||
        supervisor_failed() || !coordinator_.ownership_permitted() ||
        !coordinator_.acknowledge_atomic_commit(batch.source_offset)) {
      supervisor_->fail_closed("MATCHING_TRANSACTION_COMMIT_UNCONFIRMED");
      return false;
    }
  } catch (...) {
    supervisor_->fail_closed("MATCHING_TRANSACTION_COMMIT_UNCERTAIN");
    return false;
  }
  if (supervisor_failed() || !coordinator_.ownership_permitted()) {
    supervisor_->fail_closed("MATCHING_TRANSACTION_RUNTIME_LOST_AFTER_COMMIT");
    return false;
  }
  atomic_next_offset_ = batch.source_offset + 1;
  return true;
}

MatchingPartitionDriverStep MatchingPartitionRuntimeDriver::run_atomic_once() {
  if (supervisor_ == nullptr || supervisor_failed() ||
      coordinator_.status().state == PartitionSessionState::kFailedClosed) {
    return MatchingPartitionDriverStep::kFailedClosed;
  }
  const auto supervisor_state = supervisor_->state();
  if (supervisor_state != MatchingRuntimeSupervisorState::kRunning &&
      supervisor_state != MatchingRuntimeSupervisorState::kBackpressured) {
    return MatchingPartitionDriverStep::kFailedClosed;
  }
  if (!coordinator_.ownership_permitted()) {
    supervisor_->fail_closed("MATCHING_TRANSACTION_OWNERSHIP_LOST");
    return MatchingPartitionDriverStep::kOwnershipDenied;
  }
  const bool already_pending = coordinator_.status().pending_input_count != 0;
  PartitionReplayResult result = PartitionReplayResult::kAccepted;
  if (!already_pending) {
    result = input_driver_.poll_once_threaded();
    const auto mapped = map_result(result);
    if (mapped == MatchingPartitionDriverStep::kFailedClosed ||
        mapped == MatchingPartitionDriverStep::kOwnershipDenied) {
      supervisor_->fail_closed("MATCHING_TRANSACTION_INPUT_REJECTED");
      return mapped;
    }
    if (mapped == MatchingPartitionDriverStep::kBackpressured) {
      return mapped;
    }
  }
  if (!drain_threaded_output_until_complete()) {
    return supervisor_failed() ? MatchingPartitionDriverStep::kFailedClosed
                               : MatchingPartitionDriverStep::kBackpressured;
  }
  const auto batch = coordinator_.sealed_atomic_command();
  if (!batch) {
    if (coordinator_.status().pending_input_count == 0) {
      return MatchingPartitionDriverStep::kIdle;
    }
    supervisor_->fail_closed("MATCHING_TRANSACTION_SEALED_BATCH_INVALID");
    return MatchingPartitionDriverStep::kFailedClosed;
  }
  if (!commit_atomic_batch(*batch, std::chrono::steady_clock::now() +
                           supervisor_options_.output_drain_timeout)) {
    return MatchingPartitionDriverStep::kFailedClosed;
  }
  return MatchingPartitionDriverStep::kProcessed;
}

bool MatchingPartitionRuntimeDriver::shutdown_atomic(std::chrono::milliseconds deadline) {
  if (supervisor_ == nullptr) {
    return false;
  }
  const auto end = std::chrono::steady_clock::now() + deadline;
  bool drained = true;
  while (coordinator_.status().pending_input_count != 0 &&
         std::chrono::steady_clock::now() < end) {
    if (supervisor_failed() || !coordinator_.ownership_permitted() ||
        !drain_threaded_output_until_complete(end)) {
      drained = false;
      break;
    }
    const auto batch = coordinator_.sealed_atomic_command();
    if (!batch || !commit_atomic_batch(*batch, end)) {
      drained = false;
      break;
    }
  }
  drained &= coordinator_.status().pending_input_count == 0 &&
             coordinator_.status().pending_publication_count == 0;
  const auto now = std::chrono::steady_clock::now();
  supervisor_->shutdown(now < end
                            ? std::chrono::duration_cast<std::chrono::milliseconds>(end - now)
                            : std::chrono::milliseconds::zero());
  return drained && !supervisor_failed() && coordinator_.ownership_permitted() &&
         coordinator_.status().state != PartitionSessionState::kFailedClosed &&
         supervisor_->state() == MatchingRuntimeSupervisorState::kStopped;
}

MatchingPartitionDriverStep MatchingPartitionRuntimeDriver::run_threaded_once() {
  const auto interrupted = [this](MatchingPartitionDriverStep permitted_step) {
    if (coordinator_.status().state == PartitionSessionState::kFailedClosed ||
        supervisor_failed()) {
      return MatchingPartitionDriverStep::kFailedClosed;
    }
    return coordinator_.ownership_permitted()
               ? permitted_step
               : MatchingPartitionDriverStep::kOwnershipDenied;
  };

  if (supervisor_ == nullptr || supervisor_failed() ||
      supervisor_->state() == MatchingRuntimeSupervisorState::kStopped) {
    return coordinator_.ownership_permitted() ? MatchingPartitionDriverStep::kFailedClosed
                                              : MatchingPartitionDriverStep::kOwnershipDenied;
  }
  if (coordinator_.status().state == PartitionSessionState::kFailedClosed) {
    return MatchingPartitionDriverStep::kFailedClosed;
  }
  const auto progress =
      coordinator_.progress_publications(*publisher_, *supervisor_);
  if (progress ==
      PartitionReplayCoordinator::PublicationProgress::kUnavailable) {
    return interrupted(MatchingPartitionDriverStep::kPublicationUnavailable);
  }
  if (supervisor_failed()) {
    return MatchingPartitionDriverStep::kFailedClosed;
  }
  if (progress ==
      PartitionReplayCoordinator::PublicationProgress::kRetryPending) {
    return MatchingPartitionDriverStep::kBackpressured;
  }
  const auto result = input_driver_.poll_once_threaded();
  const auto mapped = map_result(result);
  if (mapped == MatchingPartitionDriverStep::kOwnershipDenied ||
      mapped == MatchingPartitionDriverStep::kFailedClosed) {
    return mapped;
  }
  // An unadmitted record is retained by the ingress driver. Continue draining
  // and committing only completed inputs so backpressure can clear.
  if (!drain_threaded_output_until_complete()) {
    return interrupted(MatchingPartitionDriverStep::kBackpressured);
  }
  const auto post_drain_progress =
      coordinator_.progress_publications(*publisher_, *supervisor_);
  if (post_drain_progress ==
      PartitionReplayCoordinator::PublicationProgress::kUnavailable) {
    return interrupted(MatchingPartitionDriverStep::kPublicationUnavailable);
  }
  if (!coordinator_.commit_completed(consumer_, *supervisor_)) {
    return MatchingPartitionDriverStep::kFailedClosed;
  }
  return result == PartitionReplayResult::kAccepted ? MatchingPartitionDriverStep::kProcessed
                                                    : mapped;
}

bool MatchingPartitionRuntimeDriver::drain_threaded_output_until_complete(
    std::chrono::steady_clock::time_point maximum_deadline) {
  const auto deadline = std::min(
      maximum_deadline,
      std::chrono::steady_clock::now() + supervisor_options_.output_drain_timeout);
  while (std::chrono::steady_clock::now() < deadline) {
    if (supervisor_failed()) {
      return false;
    }
    const auto result = coordinator_.drain_threaded_outputs();
    if (supervisor_failed()) {
      return false;
    }
    if (result == PartitionReplayResult::kAccepted ||
        result == PartitionReplayResult::kDuplicate) {
      return true;
    }
    if (result == PartitionReplayResult::kOwnershipDenied ||
        result == PartitionReplayResult::kFailedClosed ||
        result == PartitionReplayResult::kIdentityMismatch ||
        result == PartitionReplayResult::kMissingRetainedOpenBarrier ||
        result == PartitionReplayResult::kRetentionInsufficient) {
      return false;
    }
    std::this_thread::yield();
  }
  return false;
}

bool MatchingPartitionRuntimeDriver::supervisor_failed() {
  if (supervisor_ == nullptr) {
    return false;
  }
  return coordinator_.synchronize_supervisor_failure(*supervisor_);
}

MatchingPartitionDriverStep MatchingPartitionRuntimeDriver::map_result(
    PartitionReplayResult result) {
  switch (result) {
    case PartitionReplayResult::kOwnershipDenied:
      return MatchingPartitionDriverStep::kOwnershipDenied;
    case PartitionReplayResult::kInputBackpressured:
    case PartitionReplayResult::kOutputBackpressured:
      return MatchingPartitionDriverStep::kBackpressured;
    case PartitionReplayResult::kFailedClosed:
    case PartitionReplayResult::kIdentityMismatch:
    case PartitionReplayResult::kMissingRetainedOpenBarrier:
    case PartitionReplayResult::kRetentionInsufficient:
      return MatchingPartitionDriverStep::kFailedClosed;
    case PartitionReplayResult::kAccepted:
    case PartitionReplayResult::kDuplicate:
    case PartitionReplayResult::kRecovered:
      return MatchingPartitionDriverStep::kProcessed;
  }
  return MatchingPartitionDriverStep::kFailedClosed;
}

} // namespace simplematch::matching
