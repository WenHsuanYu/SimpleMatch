package com.simplematch.quickfixgateway.operations;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * Steady-state Local admission bounds, including Matching-specific native pressure.
 * Offset distance is neither a command count nor the age of the oldest command.
 */
record GatewayBacklogPolicy(Duration stallAfter, Duration continuousBacklogAfter) {
  GatewayBacklogPolicy {
    requirePositive(stallAfter, "stallAfter");
    requirePositive(continuousBacklogAfter, "continuousBacklogAfter");
  }

  /** Matching-supported Local windows, reused as conservative critical-consumer limits. */
  static GatewayBacklogPolicy local() {
    return new GatewayBacklogPolicy(Duration.ofSeconds(8), Duration.ofSeconds(12));
  }

  List<String> nativePressureFailures(MatchingSourceProgressHistory.Snapshot progress) {
    return progress.partitions().stream()
        .filter(partition -> partition.nativeCapacity().isEmpty())
        .map(partition -> "MATCHING_PARTITION_" + partition.owner().partitionId()
            + "_NATIVE_CAPACITY_UNVERIFIED")
        .toList();
  }

  void assess(MatchingSourceProgressHistory.Snapshot progress, TradingSystemAssessment assessment) {
    if (!progress.trusted()) {
      assessment.pause("MATCHING_SOURCE_PROGRESS_UNVERIFIED");
      return;
    }
    nativePressureFailures(progress).forEach(assessment::pause);
    for (MatchingSourceProgressHistory.Partition partition : progress.partitions()) {
      final String prefix = "MATCHING_PARTITION_" + partition.owner().partitionId();
      if (partition.offsets().committedNext() == partition.offsets().committedVisibleEnd()) {
        continue;
      }
      final Instant first = partition.backlog().firstObservedAt().orElseThrow();
      final Instant last = partition.backlog().lastDurableAdvanceAt()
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
}
