package com.simplematch.quickfixgateway.operations;

import java.util.HashSet;
import java.util.Set;

/** Applies the fixed-fleet owner, identity, recovery, and offset readiness rules. */
final class MatchingFleetReadinessAssessment {
  private final TradingSystemReadinessThresholds thresholds;
  private final TradingSystemComponentAssessment componentAssessment;

  MatchingFleetReadinessAssessment(
      TradingSystemReadinessThresholds thresholds,
      TradingSystemComponentAssessment componentAssessment) {
    this.thresholds = thresholds;
    this.componentAssessment = componentAssessment;
  }

  void assess(MatchingFleetStatus fleet, TradingSystemAssessment assessment,
      boolean requireCaughtUp) {
    componentAssessment.assessFreshness("MATCHING_FLEET", fleet.observedAt(), assessment);
    final SeenFleet seen = new SeenFleet(new HashSet<>(), new HashSet<>());
    for (MatchingPartitionStatus partition : fleet.partitions()) {
      assessPartition(partition, seen, assessment, requireCaughtUp);
    }
    for (int partitionId = 0; partitionId < thresholds.expectedPartitionCount(); partitionId++) {
      if (!seen.partitions().contains(partitionId)) {
        assessment.pause("MATCHING_PARTITION_" + partitionId + "_MISSING");
      }
    }
    if (fleet.partitions().size() != thresholds.expectedPartitionCount()) {
      assessment.pause("MATCHING_OWNER_COUNT_INVALID");
    }
  }

  private void assessPartition(
      MatchingPartitionStatus partition,
      SeenFleet seen,
      TradingSystemAssessment assessment,
      boolean requireCaughtUp) {
    final int partitionId = partition.owner().partitionId();
    final String prefix = "MATCHING_PARTITION_" + partitionId;
    if (partitionId >= thresholds.expectedPartitionCount()) {
      assessment.interrupt(prefix + "_OUT_OF_RANGE");
      return;
    }
    if (!seen.partitions().add(partitionId)) {
      assessment.interrupt(prefix + "_DUPLICATE_OWNER");
      return;
    }
    if (!seen.owners().add(partition.owner().ownerId())) {
      assessment.interrupt("MATCHING_OWNER_ID_DUPLICATED");
      return;
    }
    componentAssessment.assessIdentity(prefix, partition.identity(), assessment);
    componentAssessment.assessComponentState(prefix, partition.state(), assessment);
    componentAssessment.assessFreshness(prefix, partition.observedAt(), assessment);
    final var progress = partition.progress();
    if (!progress.recoveryComplete()) {
      assessment.pause(prefix + "_RECOVERY_INCOMPLETE");
    }
    progress.nativeCapacity().filter(capacity -> !capacity.hasHeadroom())
        .ifPresent(ignored -> assessment.pause(prefix + "_NATIVE_CAPACITY_SATURATED"));
    if (progress.committedOffset() > progress.endOffset()) {
      // Independently sampled command-end and group commit may cross.
      // Deny admission without claiming source-confirmed corruption.
      assessment.pause(prefix + "_OFFSET_SAMPLE_INCONSISTENT");
    } else if (requireCaughtUp) {
      componentAssessment.assessOffsets(
          prefix, progress.committedOffset(), progress.endOffset(), assessment);
    }
  }

  private record SeenFleet(Set<Integer> partitions, Set<String> owners) {}
}
