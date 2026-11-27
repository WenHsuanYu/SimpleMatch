#include "simplematch/matching/runtime/matching_partition_runtime_driver.hpp"

#include <algorithm>
#include <chrono>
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
      publisher_(publisher),
      cpu_affinity_(cpu_affinity == nullptr
                        ? std::make_unique<NoopRuntimeCpuAffinity>()
                        : std::move(cpu_affinity)),
      supervisor_options_(std::move(supervisor_options)) {}

MatchingPartitionRuntimeDriver::~MatchingPartitionRuntimeDriver() {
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
  const auto prepared =
      coordinator_.prepare_recovery(consumer_, baseline_store);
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
  }
  return true;
}

MatchingPartitionDriverStep MatchingPartitionRuntimeDriver::run_once() {
  return run_threaded_once();
}

bool MatchingPartitionRuntimeDriver::shutdown(std::chrono::milliseconds deadline) {
  if (supervisor_ == nullptr) {
    return true;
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
    if (coordinator_.progress_publications(publisher_, *supervisor_) ==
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
         supervisor_->state() == MatchingRuntimeSupervisorState::kStopped;
}

MatchingPartitionDriverStep MatchingPartitionRuntimeDriver::run_threaded_once() {
  if (supervisor_ == nullptr || supervisor_failed() ||
      supervisor_->state() == MatchingRuntimeSupervisorState::kStopped) {
    return coordinator_.ownership_permitted() ? MatchingPartitionDriverStep::kFailedClosed
                                              : MatchingPartitionDriverStep::kOwnershipDenied;
  }
  if (coordinator_.status().state == PartitionSessionState::kFailedClosed) {
    return MatchingPartitionDriverStep::kFailedClosed;
  }
  const auto progress =
      coordinator_.progress_publications(publisher_, *supervisor_);
  if (progress ==
      PartitionReplayCoordinator::PublicationProgress::kUnavailable) {
    if (coordinator_.status().state == PartitionSessionState::kFailedClosed ||
        supervisor_failed()) {
      return MatchingPartitionDriverStep::kFailedClosed;
    }
    return coordinator_.ownership_permitted()
               ? MatchingPartitionDriverStep::kPublicationUnavailable
               : MatchingPartitionDriverStep::kOwnershipDenied;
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
    if (coordinator_.status().state == PartitionSessionState::kFailedClosed ||
        supervisor_failed()) {
      return MatchingPartitionDriverStep::kFailedClosed;
    }
    return coordinator_.ownership_permitted()
               ? MatchingPartitionDriverStep::kBackpressured
               : MatchingPartitionDriverStep::kOwnershipDenied;
  }
  const auto post_drain_progress =
      coordinator_.progress_publications(publisher_, *supervisor_);
  if (post_drain_progress ==
      PartitionReplayCoordinator::PublicationProgress::kUnavailable) {
    if (coordinator_.status().state == PartitionSessionState::kFailedClosed ||
        supervisor_failed()) {
      return MatchingPartitionDriverStep::kFailedClosed;
    }
    return coordinator_.ownership_permitted()
               ? MatchingPartitionDriverStep::kPublicationUnavailable
               : MatchingPartitionDriverStep::kOwnershipDenied;
  }
  if (!coordinator_.commit_completed(consumer_, *supervisor_)) {
    return MatchingPartitionDriverStep::kFailedClosed;
  }
  return result == PartitionReplayResult::kAccepted ? MatchingPartitionDriverStep::kProcessed
                                                    : mapped;
}

bool MatchingPartitionRuntimeDriver::drain_threaded_output_until_complete() {
  const auto deadline =
      std::chrono::steady_clock::now() + supervisor_options_.output_drain_timeout;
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
    PartitionReplayResult result) const {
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
