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
 * <p>The driver delegates publication progress and contiguous commit to the
 * coordinator's private lifecycle. The matching core is never given a
 * publisher, consumer, or commit callback.</p>
 */
class MatchingPartitionRuntimeDriver {
public:
  MatchingPartitionRuntimeDriver(
      DirectPartitionKafkaConsumer &consumer,
      PartitionReplayCoordinator &coordinator,
      MatchingEventPublisher &publisher,
      std::unique_ptr<RuntimeCpuAffinity> cpu_affinity = nullptr,
      RuntimeSupervisorOptions supervisor_options = {});

  MatchingPartitionRuntimeDriver(const MatchingPartitionRuntimeDriver&) = delete;
  MatchingPartitionRuntimeDriver& operator=(const MatchingPartitionRuntimeDriver&) = delete;
  MatchingPartitionRuntimeDriver(MatchingPartitionRuntimeDriver&&) = delete;
  MatchingPartitionRuntimeDriver& operator=(MatchingPartitionRuntimeDriver&&) = delete;
  ~MatchingPartitionRuntimeDriver();

  /** Assigns the fixed partition after ownership has been confirmed. */
  [[nodiscard]] bool start(const PvcBaselineMetadataStore *baseline_store = nullptr);

  /** Executes one bounded poll, output-publication, and offset-commit cycle. */
  [[nodiscard]] MatchingPartitionDriverStep run_once();

  /** Stops ingress, drains publication ACKs without committing, and joins the
   * writer. */
  [[nodiscard]] bool shutdown(std::chrono::milliseconds deadline);

private:
  /** Latches an asynchronous Supervisor failure into the Coordinator. */
  [[nodiscard]] bool supervisor_failed();
  [[nodiscard]] MatchingPartitionDriverStep run_threaded_once();
  [[nodiscard]] bool drain_threaded_output_until_complete();
  [[nodiscard]] static MatchingPartitionDriverStep map_result(PartitionReplayResult result);

  DirectPartitionKafkaConsumer &consumer_;
  DirectPartitionRuntimeDriver input_driver_;
  PartitionReplayCoordinator &coordinator_;
  MatchingEventPublisher &publisher_;
  std::unique_ptr<RuntimeCpuAffinity> cpu_affinity_;
  RuntimeSupervisorOptions supervisor_options_;
  std::unique_ptr<MatchingRuntimeSupervisor> supervisor_;
};

}  // namespace simplematch::matching
