#include "simplematch/matching/runtime/matching_partition_runtime_driver.hpp"

#include <atomic>
#include <chrono>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <variant>

#include <fmt/format.h>

#include "simplematch/matching/runtime/matching_event_publisher.hpp"
#include "simplematch/matching/runtime/matching_runtime_supervisor.hpp"
#include "simplematch/matching/runtime/partition_replay_coordinator.hpp"

namespace simplematch::matching {
namespace {
constexpr auto kDestructorShutdownDeadline = std::chrono::seconds(5);

void report_atomic_failure(MatchingRuntimeSupervisor& supervisor, std::string_view reason,
                           const PartitionReplayCoordinator::AtomicCommandBatch* batch = nullptr) {
  std::string terminal_reason(reason);
  if (batch != nullptr) {
    try {
      terminal_reason += fmt::format(" source_offset={} outputs={}",
                                     batch->source_offset, batch->outputs.size());
    } catch (...) {
      // Formatting or append failure leaves the original reason intact.
      supervisor.fail_closed(std::move(terminal_reason));
      return;
    }
  }
  supervisor.fail_closed(std::move(terminal_reason));
}
}  // namespace

// Explicit dependencies preserve ownership and distinguish driver collaborators.
// NOLINTNEXTLINE(readability-function-size)
MatchingPartitionRuntimeDriver::MatchingPartitionRuntimeDriver(
    DirectPartitionKafkaConsumer &consumer,
    PartitionReplayCoordinator &coordinator,
    AtomicCommandPublisher &publisher,
    std::unique_ptr<RuntimeCpuAffinity> cpu_affinity,
    RuntimeSupervisorOptions supervisor_options,
    CommittedEventHistoryReader* event_history_reader)
    : consumer_(consumer), coordinator_(coordinator),
      atomic_publisher_(publisher),
      event_history_reader_(event_history_reader),
      cpu_affinity_(cpu_affinity == nullptr
                        ? std::make_unique<NoopRuntimeCpuAffinity>()
                        : std::move(cpu_affinity)),
      supervisor_options_(supervisor_options) {}

MatchingPartitionRuntimeDriver::~MatchingPartitionRuntimeDriver() {
  atomic_publisher_.revoke_runtime_permission();
  if (supervisor_ != nullptr) {
    supervisor_->shutdown(kDestructorShutdownDeadline);
  }
}

bool MatchingPartitionRuntimeDriver::start(const std::atomic<bool>& shutdown_requested) {
  pending_threaded_record_.reset();
  supervisor_ = std::make_unique<MatchingRuntimeSupervisor>(
      coordinator_.runtime(),
      std::move(cpu_affinity_),
      supervisor_options_);
  if (!supervisor_->start() || shutdown_requested.load(std::memory_order_relaxed)) {
    return false;
  }
  consumer_.assign(coordinator_.assignment());
  if (shutdown_requested.load(std::memory_order_relaxed) ||
      !prepare_atomic_recovery(shutdown_requested)) {
    return false;
  }
  if (!atomic_next_offset_) {
    supervisor_->fail_closed("MATCHING_TRANSACTION_SOURCE_BOUNDARY_INVALID");
    return false;
  }
  const auto prepared =
      coordinator_.prepare_recovery(consumer_, RecoveryNextOffset{*atomic_next_offset_},
                                    shutdown_requested);
  if (const auto* failure =
          std::get_if<PartitionReplayCoordinator::PreparationFailure>(&prepared)) {
    supervisor_->fail_closed(failure->reason);
    return false;
  }
  if (std::holds_alternative<PartitionReplayCoordinator::RecoveryCancelled>(prepared) ||
      shutdown_requested.load(std::memory_order_relaxed) ||
      !supervisor_->release_startup()) {
    return false;
  }
  if (const auto* plan =
          std::get_if<PartitionReplayCoordinator::ReplayPlan>(&prepared)) {
    if (!replay_and_seek(*plan, shutdown_requested)) {
      return false;
    }
  } else {
    if (shutdown_requested.load(std::memory_order_relaxed)) {
      return false;
    }
    consumer_.seek(0);
  }
  return verify_recovery_boundary(shutdown_requested) &&
         restore_strict_execution_time_floor(shutdown_requested);
}

bool MatchingPartitionRuntimeDriver::restore_strict_execution_time_floor(
    const std::atomic<bool>& shutdown_requested) {
  if (coordinator_.execution_time_policy() != ExecutionTimePolicy::kEnforceMonotonic) {
    return true;
  }
  if (!atomic_next_offset_.has_value()) {
    supervisor_->fail_closed("MATCHING_TRANSACTION_RECOVERY_BOUNDARY_CHANGED");
    return false;
  }
  if (!coordinator_.restore_strict_execution_time_floor(
          event_history_reader_, RecoveryNextOffset{*atomic_next_offset_},
          shutdown_requested)) {
    if (!shutdown_requested.load(std::memory_order_relaxed)) {
      supervisor_->fail_closed(coordinator_.failure_reason_.empty()
                                   ? "MATCHING_STRICT_TIME_RECOVERY_FAILED"
                                   : coordinator_.failure_reason_);
    }
    return false;
  }
  return verify_recovery_boundary(shutdown_requested);
}

bool MatchingPartitionRuntimeDriver::verify_recovery_boundary(
    const std::atomic<bool>& shutdown_requested) {
  if (shutdown_requested.load(std::memory_order_relaxed)) {
    return false;
  }
  const auto current = consumer_.offsets();
  if (!atomic_next_offset_.has_value() ||
      current.earliest_retained_offset != 0 ||
      current.committed_offset != atomic_next_offset_ ||
      current.end_offset < *atomic_next_offset_ ||
      supervisor_failed()) {
    supervisor_->fail_closed("MATCHING_TRANSACTION_RECOVERY_BOUNDARY_CHANGED");
    return false;
  }
  return !shutdown_requested.load(std::memory_order_relaxed);
}

bool MatchingPartitionRuntimeDriver::prepare_atomic_recovery(
    const std::atomic<bool>& shutdown_requested) {
  // Resolve predecessor transactions before trusting the broker boundary.
  atomic_publisher_.set_runtime_permitted([this] {
    const auto state = supervisor_->state();
    return state == MatchingRuntimeSupervisorState::kParked ||
           state == MatchingRuntimeSupervisorState::kRunning;
  });
  constexpr auto initialization_budget = std::chrono::seconds(60);
  if (shutdown_requested.load(std::memory_order_relaxed)) {
    return false;
  }
  if (!atomic_publisher_.initialize(std::chrono::steady_clock::now() +
                                     initialization_budget, shutdown_requested)) {
    const auto& reason = atomic_publisher_.failure_reason();
    if (reason.empty() && shutdown_requested.load(std::memory_order_relaxed) &&
        !supervisor_failed()) {
      return false;
    }
    report_atomic_failure(*supervisor_, reason.empty()
        ? "MATCHING_TRANSACTION_INITIALIZATION_FAILED stage=init" : reason);
    return false;
  }
  if (supervisor_failed()) {
    report_atomic_failure(*supervisor_, "MATCHING_TRANSACTION_INITIALIZATION_PERMISSION_LOST "
                                      "stage=init native_init=confirmed");
    return false;
  }
  if (shutdown_requested.load(std::memory_order_relaxed)) {
    return false;
  }
  const auto stable = consumer_.offsets();
  if (!stable.committed_offset || stable.earliest_retained_offset != 0 ||
      *stable.committed_offset < 0 || *stable.committed_offset > stable.end_offset) {
    supervisor_->fail_closed("MATCHING_TRANSACTION_SOURCE_BOUNDARY_INVALID");
    return false;
  }
  atomic_next_offset_ = stable.committed_offset;
  return !shutdown_requested.load(std::memory_order_relaxed);
}

bool MatchingPartitionRuntimeDriver::replay_and_seek(
    const PartitionReplayCoordinator::ReplayPlan& plan,
    const std::atomic<bool>& shutdown_requested) {
  const ThreadedRecoveryStep execution_step = [this] {
    return drain_threaded_output_until_complete()
               ? ThreadedRecoveryStepResult::kCompleted
               : ThreadedRecoveryStepResult::kStopped;
  };
  const auto execution =
      coordinator_.execute_recovery(consumer_, plan, execution_step, shutdown_requested);
  if (std::holds_alternative<PartitionReplayCoordinator::RecoveryCancelled>(execution)) {
    return false;
  }
  const auto* recovered =
      std::get_if<PartitionReplayCoordinator::Recovered>(&execution);
  if (recovered == nullptr) {
    const auto& stopped =
        std::get<PartitionReplayCoordinator::RecoveryStopped>(execution);
    std::string reason(stopped.reason);
    try {
      reason += fmt::format(" partition={} result={} offset={}",
                            coordinator_.assignment_.partition,
                            static_cast<int>(stopped.result), stopped.offset);
    } catch (...) {
      // Formatting or append failure leaves the original reason intact.
      supervisor_->fail_closed(std::move(reason));
      return false;
    }
    supervisor_->fail_closed(std::move(reason));
    return false;
  }
  if (recovered->next.value != atomic_next_offset_) {
    supervisor_->fail_closed("MATCHING_TRANSACTION_REPLAY_BOUNDARY_CHANGED");
    return false;
  }
  if (shutdown_requested.load(std::memory_order_relaxed)) {
    return false;
  }
  consumer_.seek(recovered->next.value);
  return true;
}

std::string MatchingPartitionRuntimeDriver::failure_reason() const {
  if (supervisor_ != nullptr) {
    auto reason = supervisor_->failure_reason();
    if (!reason.empty()) {
      return reason;
    }
  }
  return coordinator_.failure_reason_;
}

MatchingPartitionDriverStep MatchingPartitionRuntimeDriver::commit_atomic_batch(
    PartitionReplayCoordinator::AtomicCommandBatch& batch,
    std::chrono::steady_clock::time_point deadline,
    const std::atomic<bool>& shutdown_requested) {
  const auto fail = [&](std::string_view reason) {
    report_atomic_failure(*supervisor_, reason, &batch);
    return MatchingPartitionDriverStep::kFailedClosed;
  };
  if (!atomic_next_offset_ || batch.source_offset != *atomic_next_offset_ ||
      *atomic_next_offset_ == std::numeric_limits<std::int64_t>::max()) {
    return fail("MATCHING_TRANSACTION_SOURCE_SEQUENCE_INVALID native_commit=not_attempted");
  }
  auto admission = supervisor_->try_begin_external_effect();
  if (!admission) {
    return fail("MATCHING_TRANSACTION_ADMISSION_DENIED native_commit=not_attempted");
  }
  if (shutdown_requested.load(std::memory_order_relaxed)) {
    return MatchingPartitionDriverStep::kStopped;
  }
  bool commit_confirmed = false;
  try {
    if (!atomic_publisher_.publish_command(batch.source_offset, batch.outputs, deadline)) {
      const auto& reason = atomic_publisher_.failure_reason();
      return fail(reason.empty() ? "MATCHING_TRANSACTION_PUBLICATION_FAILED" : reason);
    }
    commit_confirmed = true;
    if (supervisor_failed()) {
      return fail("MATCHING_TRANSACTION_RUNTIME_LOST_AFTER_COMMIT stage=local_ack "
                  "native_commit=confirmed local_ack=not_attempted");
    }
    if (!coordinator_.acknowledge_atomic_commit(batch.source_offset)) {
      return fail("MATCHING_TRANSACTION_LOCAL_ACK_FAILED stage=local_ack native_commit=confirmed");
    }
  } catch (...) {
    return fail(commit_confirmed
        ? "MATCHING_TRANSACTION_POST_COMMIT_EXCEPTION native_commit=confirmed"
        : "MATCHING_TRANSACTION_PUBLICATION_EXCEPTION native_commit=unknown");
  }
  if (supervisor_failed()) {
    return fail("MATCHING_TRANSACTION_RUNTIME_LOST_AFTER_COMMIT stage=local_ack "
                "native_commit=confirmed local_ack=confirmed");
  }
  atomic_next_offset_ = batch.source_offset + 1;
  return MatchingPartitionDriverStep::kProcessed;
}

MatchingPartitionDriverStep MatchingPartitionRuntimeDriver::poll_once_threaded(
    const std::atomic<bool>& shutdown_requested) {
  if (!pending_threaded_record_.has_value()) {
    pending_threaded_record_ = consumer_.poll();
  }
  if (supervisor_failed()) {
    return MatchingPartitionDriverStep::kFailedClosed;
  }
  if (shutdown_requested.load(std::memory_order_relaxed)) {
    return MatchingPartitionDriverStep::kStopped;
  }
  if (!pending_threaded_record_.has_value()) {
    return MatchingPartitionDriverStep::kIdle;
  }
  const auto result =
      coordinator_.ingest_for_threaded_writer(*pending_threaded_record_);
  if (result != PartitionReplayResult::kInputBackpressured &&
      result != PartitionReplayResult::kOutputBackpressured) {
    pending_threaded_record_.reset();
  }
  return map_result(result);
}

MatchingPartitionDriverStep MatchingPartitionRuntimeDriver::run_once(
    const std::atomic<bool>& shutdown_requested) {
  if (supervisor_ == nullptr || supervisor_failed() ||
      coordinator_.status().state == PartitionSessionState::kFailedClosed ||
      supervisor_->state() != MatchingRuntimeSupervisorState::kRunning) {
    return MatchingPartitionDriverStep::kFailedClosed;
  }
  if (shutdown_requested.load(std::memory_order_relaxed)) {
    return MatchingPartitionDriverStep::kStopped;
  }
  const bool already_pending = coordinator_.status().pending_input_count != 0;
  if (!already_pending) {
    const auto mapped = poll_once_threaded(shutdown_requested);
    if (mapped == MatchingPartitionDriverStep::kFailedClosed) {
      supervisor_->fail_closed(coordinator_.failure_reason_.empty()
                                   ? "MATCHING_TRANSACTION_INPUT_REJECTED"
                                   : coordinator_.failure_reason_);
      return mapped;
    }
    if (mapped == MatchingPartitionDriverStep::kBackpressured ||
        mapped == MatchingPartitionDriverStep::kStopped) {
      return mapped;
    }
  }
  if (shutdown_requested.load(std::memory_order_relaxed)) {
    return MatchingPartitionDriverStep::kStopped;
  }
  if (!drain_threaded_output_until_complete()) {
    return supervisor_failed() ||
                   coordinator_.status().state == PartitionSessionState::kFailedClosed
               ? MatchingPartitionDriverStep::kFailedClosed
               : MatchingPartitionDriverStep::kBackpressured;
  }
  if (shutdown_requested.load(std::memory_order_relaxed)) {
    return MatchingPartitionDriverStep::kStopped;
  }
  auto batch = coordinator_.sealed_atomic_command();
  if (!batch) {
    if (coordinator_.status().pending_input_count == 0) {
      return MatchingPartitionDriverStep::kIdle;
    }
    supervisor_->fail_closed("MATCHING_TRANSACTION_SEALED_BATCH_INVALID");
    return MatchingPartitionDriverStep::kFailedClosed;
  }
  return commit_atomic_batch(*batch, std::chrono::steady_clock::now() +
                             supervisor_options_.output_drain_timeout, shutdown_requested);
}

bool MatchingPartitionRuntimeDriver::shutdown(std::chrono::milliseconds deadline) {
  if (supervisor_ == nullptr) {
    return false;
  }
  atomic_publisher_.revoke_runtime_permission();
  supervisor_->shutdown(deadline);
  return !supervisor_failed() &&
         coordinator_.status().state != PartitionSessionState::kFailedClosed &&
         supervisor_->state() == MatchingRuntimeSupervisorState::kStopped;
}

bool MatchingPartitionRuntimeDriver::drain_threaded_output_until_complete() {
  const auto deadline = std::chrono::steady_clock::now() +
                        supervisor_options_.output_drain_timeout;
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
    if (result == PartitionReplayResult::kFailedClosed ||
        result == PartitionReplayResult::kIdentityMismatch ||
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
    case PartitionReplayResult::kInputBackpressured:
    case PartitionReplayResult::kOutputBackpressured:
      return MatchingPartitionDriverStep::kBackpressured;
    case PartitionReplayResult::kFailedClosed:
    case PartitionReplayResult::kIdentityMismatch:
    case PartitionReplayResult::kRetentionInsufficient:
      return MatchingPartitionDriverStep::kFailedClosed;
    case PartitionReplayResult::kAccepted:
    case PartitionReplayResult::kDuplicate:
      return MatchingPartitionDriverStep::kProcessed;
  }
  return MatchingPartitionDriverStep::kFailedClosed;
}

} // namespace simplematch::matching
