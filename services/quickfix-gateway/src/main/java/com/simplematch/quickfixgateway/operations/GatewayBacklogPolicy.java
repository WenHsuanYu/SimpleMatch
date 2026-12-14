package com.simplematch.quickfixgateway.operations;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

/**
 * Steady-state Local admission bounds, including Matching-specific native pressure.
 * Offset distance is neither a command count nor the age of the oldest command.
 */
record GatewayBacklogPolicy(Duration stallAfter, Duration continuousBacklogAfter,
    Optional<NativePressureLimits> nativePressureLimits) {
  GatewayBacklogPolicy {
    requirePositive(stallAfter, "stallAfter");
    requirePositive(continuousBacklogAfter, "continuousBacklogAfter");
    OperationalStatusValidation.required(nativePressureLimits, "nativePressureLimits");
  }

  /** Matching-supported Local windows, reused as conservative critical-consumer limits. */
  static GatewayBacklogPolicy local() {
    return new GatewayBacklogPolicy(Duration.ofSeconds(8), Duration.ofSeconds(12),
        Optional.empty());
  }

  List<String> nativePressureFailures(MatchingSourceProgressHistory.Snapshot progress) {
    if (nativePressureLimits.isEmpty()) {
      return progress.partitions().stream()
          .filter(partition -> partition.nativeCapacity().isEmpty())
          .map(partition -> "MATCHING_PARTITION_" + partition.partitionId()
              + "_NATIVE_CAPACITY_UNVERIFIED")
          .toList();
    }
    final NativePressureLimits limits = nativePressureLimits.orElseThrow();
    return progress.partitions().stream()
        .flatMap(partition -> limits.failure(partition).stream()).toList();
  }

  void assess(MatchingSourceProgressHistory.Snapshot progress, TradingSystemAssessment assessment) {
    if (!progress.trusted()) {
      assessment.pause("MATCHING_SOURCE_PROGRESS_UNVERIFIED");
      return;
    }
    nativePressureFailures(progress).forEach(assessment::pause);
    for (MatchingSourceProgressHistory.Partition partition : progress.partitions()) {
      final String prefix = "MATCHING_PARTITION_" + partition.partitionId();
      if (partition.committedNext() == partition.committedVisibleEnd()) {
        continue;
      }
      final Instant first = partition.firstObservedBacklogAt().orElseThrow();
      final Instant last = partition.lastDurableAdvanceAt()
          .filter(advance -> advance.isAfter(first)).orElse(first);
      assessWindow(prefix, first, last, assessment);
    }
  }

  void assessCriticalConsumers(CriticalConsumerProgressHistory.Snapshot progress,
      TradingSystemAssessment assessment) {
    if (!progress.trusted()) {
      assessment.pause("CRITICAL_CONSUMER_SOURCE_PROGRESS_UNVERIFIED");
      return;
    }
    for (var partition : progress.partitions()) {
      final String prefix = "CRITICAL_CONSUMER_" + partition.component()
          + "_PARTITION_" + partition.progress().partitionId();
      partition.backlog().ifPresent(window -> assessWindow(prefix, window.firstObservedAt(),
          window.lastAdvanceOrStart(), assessment));
    }
  }

  private void assessWindow(String prefix, Instant first, Instant last,
      TradingSystemAssessment assessment) {
    if (expired(last, assessment.now(), stallAfter)) {
      assessment.pause(prefix + "_BACKLOG_STALLED");
    }
    // Continuing commits cannot authorize an indefinitely growing source backlog.
    if (expired(first, assessment.now(), continuousBacklogAfter)) {
      assessment.pause(prefix + "_BACKLOG_DRAIN_WINDOW_EXCEEDED");
    }
  }

  private static boolean expired(Instant since, Instant now, Duration limit) {
    return Duration.between(since, now).compareTo(limit) >= 0;
  }

  private static void requirePositive(Duration value, String name) {
    if (OperationalStatusValidation.nonNegative(value, name).isZero()) {
      throw new IllegalArgumentException(name + " must be positive");
    }
  }

  /**
   * Explicit candidate pressure watermarks for current counts, not historical peak occupancy.
   * No deployment defaults are inferred from physical capacities or Kafka offset distance.
   */
  record NativePressureLimits(long inputOccupancy, long outputOccupancy,
      long pendingInputs, long pendingPublications) {
    NativePressureLimits {
      if (inputOccupancy <= 0 || outputOccupancy <= 0
          || pendingInputs <= 0 || pendingPublications <= 0) {
        throw new IllegalArgumentException("Native pressure limits must be positive");
      }
    }

    private Optional<String> failure(MatchingSourceProgressHistory.Partition partition) {
      final String prefix = "MATCHING_PARTITION_" + partition.partitionId();
      if (partition.nativeCapacity().isEmpty()) {
        return Optional.of(prefix + "_NATIVE_CAPACITY_UNVERIFIED");
      }
      final MatchingNativeCapacity capacity = partition.nativeCapacity().orElseThrow();
      if (inputOccupancy > capacity.inputRing().capacity()
          || outputOccupancy > capacity.outputRing().capacity()
          || pendingInputs > capacity.inputRing().capacity()
          || pendingPublications > capacity.pendingPublicationsCapacity()) {
        return Optional.of(prefix + "_NATIVE_PRESSURE_LIMITS_INVALID");
      }
      if (capacity.inputRing().occupancy() >= inputOccupancy
          || capacity.outputRing().occupancy() >= outputOccupancy
          || capacity.pendingInputs() >= pendingInputs
          || capacity.pendingPublications() >= pendingPublications) {
        return Optional.of(prefix + "_NATIVE_PRESSURE_LIMIT_EXCEEDED");
      }
      return Optional.empty();
    }
  }
}
