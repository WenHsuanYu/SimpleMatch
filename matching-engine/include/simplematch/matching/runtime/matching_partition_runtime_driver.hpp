#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>

#include "simplematch/matching/runtime/matching_event_publisher.hpp"
#include "simplematch/matching/runtime/matching_runtime_supervisor.hpp"
#include "simplematch/matching/runtime/partition_replay_coordinator.hpp"

namespace simplematch::matching {

/** Result of one bounded poll, publish, and contiguous-commit driver step. */
enum class MatchingPartitionDriverStep {
  kIdle,
  kProcessed,
  kBackpressured,
  kFailedClosed,
  kStopped
};

/**
 * Coordinates the infrastructure adapters around one partition replay
 * coordinator.
 *
 * Commits each sealed command's outputs and source next-offset atomically.
 * The Matching Core knows neither transport.
 */
class MatchingPartitionRuntimeDriver {
public:
  MatchingPartitionRuntimeDriver(
      DirectPartitionKafkaConsumer &consumer,
      PartitionReplayCoordinator &coordinator,
      AtomicCommandPublisher &publisher,
      std::unique_ptr<RuntimeCpuAffinity> cpu_affinity = nullptr,
      RuntimeSupervisorOptions supervisor_options = {},
      CommittedEventHistoryReader* event_history_reader = nullptr);

  MatchingPartitionRuntimeDriver(const MatchingPartitionRuntimeDriver&) = delete;
  MatchingPartitionRuntimeDriver& operator=(const MatchingPartitionRuntimeDriver&) = delete;
  MatchingPartitionRuntimeDriver(MatchingPartitionRuntimeDriver&&) = delete;
  MatchingPartitionRuntimeDriver& operator=(MatchingPartitionRuntimeDriver&&) = delete;
  ~MatchingPartitionRuntimeDriver();

  /** Assigns the fixed partition and recovers the stable Kafka boundary.
   * A requested stop returns false without latching a failure. */
  [[nodiscard]] bool start(const std::atomic<bool>& shutdown_requested);

  /** Executes one bounded poll and complete command publication cycle. */
  [[nodiscard]] MatchingPartitionDriverStep run_once(
      const std::atomic<bool>& shutdown_requested);

  /** Revokes publication and joins the writer without committing pending commands. */
  [[nodiscard]] bool shutdown(std::chrono::milliseconds deadline);

  /** Reads the first latched failure on the owner thread without sampling status. */
  [[nodiscard]] std::string failure_reason() const;

private:
  [[nodiscard]] MatchingPartitionDriverStep poll_once_threaded(
      const std::atomic<bool>& shutdown_requested);
  [[nodiscard]] bool prepare_atomic_recovery(const std::atomic<bool>& shutdown_requested);
  [[nodiscard]] bool verify_recovery_boundary(const std::atomic<bool>& shutdown_requested);
  [[nodiscard]] bool restore_strict_execution_time_floor(
      const std::atomic<bool>& shutdown_requested);
  [[nodiscard]] bool replay_and_seek(
      const PartitionReplayCoordinator::ReplayPlan& plan,
      const std::atomic<bool>& shutdown_requested);
  [[nodiscard]] MatchingPartitionDriverStep commit_atomic_batch(
      PartitionReplayCoordinator::AtomicCommandBatch& batch,
      std::chrono::steady_clock::time_point deadline,
      const std::atomic<bool>& shutdown_requested);
  /** Latches an asynchronous Supervisor failure into the Coordinator. */
  [[nodiscard]] bool supervisor_failed();
  [[nodiscard]] bool drain_threaded_output_until_complete();
  [[nodiscard]] static MatchingPartitionDriverStep map_result(PartitionReplayResult result);

  DirectPartitionKafkaConsumer &consumer_;
  PartitionReplayCoordinator &coordinator_;
  AtomicCommandPublisher& atomic_publisher_;
  CommittedEventHistoryReader* event_history_reader_{nullptr};
  // Retry a backpressured record before polling another.
  std::optional<AssignedCommandRecord> pending_threaded_record_;
  std::optional<std::int64_t> atomic_next_offset_;
  std::unique_ptr<RuntimeCpuAffinity> cpu_affinity_;
  RuntimeSupervisorOptions supervisor_options_;
  std::unique_ptr<MatchingRuntimeSupervisor> supervisor_;
};

}  // namespace simplematch::matching
