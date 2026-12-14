#pragma once

#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>

#include "simplematch/matching/runtime/matching_event_publisher.hpp"
#include "simplematch/matching/runtime/matching_runtime_supervisor.hpp"
#include "simplematch/matching/runtime/partition_replay_coordinator.hpp"

namespace simplematch::matching {

/** Result of one bounded poll, publish, and contiguous-commit driver step. */
enum class MatchingPartitionDriverStep {
  kIdle,
  kProcessed,
  kBackpressured,
  kOwnershipDenied,
  kPublicationUnavailable,
  kFailedClosed
};

/**
 * Coordinates the infrastructure adapters around one partition replay
 * coordinator.
 *
 * <p>Production commits each sealed command's outputs and source next-offset
 * atomically. The legacy independent publisher is retained only for existing
 * test and fixture callers. The Matching Core knows neither transport.</p>
 */
class MatchingPartitionRuntimeDriver {
public:
  MatchingPartitionRuntimeDriver(
      DirectPartitionKafkaConsumer &consumer,
      PartitionReplayCoordinator &coordinator,
      MatchingEventPublisher &publisher,
      std::unique_ptr<RuntimeCpuAffinity> cpu_affinity = nullptr,
      RuntimeSupervisorOptions supervisor_options = {});
  MatchingPartitionRuntimeDriver(
      DirectPartitionKafkaConsumer &consumer,
      PartitionReplayCoordinator &coordinator,
      AtomicCommandPublisher &publisher,
      std::unique_ptr<RuntimeCpuAffinity> cpu_affinity = nullptr,
      RuntimeSupervisorOptions supervisor_options = {});

  MatchingPartitionRuntimeDriver(const MatchingPartitionRuntimeDriver&) = delete;
  MatchingPartitionRuntimeDriver& operator=(const MatchingPartitionRuntimeDriver&) = delete;
  MatchingPartitionRuntimeDriver(MatchingPartitionRuntimeDriver&&) = delete;
  MatchingPartitionRuntimeDriver& operator=(MatchingPartitionRuntimeDriver&&) = delete;
  ~MatchingPartitionRuntimeDriver();

  /** Assigns the fixed partition after ownership has been confirmed. */
  [[nodiscard]] bool start(const PvcBaselineMetadataStore *baseline_store = nullptr);

  /** Executes one bounded poll and complete command publication cycle. */
  [[nodiscard]] MatchingPartitionDriverStep run_once();

  /** Stops ingress, drains accepted command transactions and joins the writer. */
  [[nodiscard]] bool shutdown(std::chrono::milliseconds deadline);

  /** Graceful owner handover: drain every accepted atomic command before stopping.
   * A failed or uncertain transaction forbids Lease release by the caller. */
  [[nodiscard]] bool shutdown_for_handover(std::chrono::milliseconds deadline);

private:
  [[nodiscard]] bool shutdown_impl(std::chrono::milliseconds deadline,
                                   bool commit_final_offset);
  [[nodiscard]] bool commit_final_offset_for_handover(
      std::chrono::steady_clock::time_point deadline);
  [[nodiscard]] MatchingPartitionDriverStep run_atomic_once();
  [[nodiscard]] bool shutdown_atomic(std::chrono::milliseconds deadline);
  [[nodiscard]] bool commit_atomic_batch(
      const PartitionReplayCoordinator::AtomicCommandBatch& batch,
      std::chrono::steady_clock::time_point deadline);
  /** Latches an asynchronous Supervisor failure into the Coordinator. */
  [[nodiscard]] bool supervisor_failed();
  [[nodiscard]] MatchingPartitionDriverStep run_threaded_once();
  [[nodiscard]] bool drain_threaded_output_until_complete(
      std::chrono::steady_clock::time_point maximum_deadline =
          std::chrono::steady_clock::time_point::max());
  [[nodiscard]] static MatchingPartitionDriverStep map_result(PartitionReplayResult result);

  DirectPartitionKafkaConsumer &consumer_;
  DirectPartitionRuntimeDriver input_driver_;
  PartitionReplayCoordinator &coordinator_;
  MatchingEventPublisher *publisher_{};
  AtomicCommandPublisher *atomic_publisher_{};
  std::optional<std::int64_t> atomic_next_offset_;
  std::unique_ptr<RuntimeCpuAffinity> cpu_affinity_;
  RuntimeSupervisorOptions supervisor_options_;
  std::unique_ptr<MatchingRuntimeSupervisor> supervisor_;
};

}  // namespace simplematch::matching
