package com.simplematch.tools.kubernetes;

import java.util.List;

/** Measures PostgreSQL pressure in the run-owned Pod and checks sampled diagnostic headroom. */
final class KubernetesMarketDataPressureResources {
  private static final String MARKET_DATA_SLOT = "market_data_projection_outbox";
  private static final long DIAGNOSTIC_SEGMENTS = 16;
  private static final long MAINTENANCE_SEGMENTS = 2;
  private final KubernetesMarketDataPressureStorage storage;
  private Sample initial;
  private Budget budget;
  private Work pending;

  KubernetesMarketDataPressureResources(
      KubernetesScenarioTarget target, KubernetesPostgres postgres) throws Exception {
    storage = new KubernetesMarketDataPressureStorage(target, postgres);
  }

  /** Reads all slot positions, WAL inventory, allocated blocks and actual filesystem headroom. */
  Sample sample() throws Exception {
    return storage.sample();
  }

  /** Admits one bounded work interval before it starts; not a concurrent-writer quota. */
  Work before(String phase, boolean maintenance) throws Exception {
    if (pending != null) {
      throw new IllegalStateException("Previous storage interval not completed");
    }
    final var observed = sample();
    initializeIfAbsent(observed);
    requireSameAllocationUnits(observed);
    final long maintenanceAllowance =
        Math.multiplyExact(MAINTENANCE_SEGMENTS, initial.segmentBytes());
    final long reserve = budget == null ? maintenanceAllowance : budget.reserveBytes();
    final long measuredAllowance =
        budget == null ? maintenanceAllowance : budget.nextIntervalBytes();
    final var policy =
        new Policy(
            Math.multiplyExact(DIAGNOSTIC_SEGMENTS, initial.segmentBytes()),
            reserve,
            maintenance ? Math.max(maintenanceAllowance, measuredAllowance) : measuredAllowance);
    if (!policy.admits(initial.storage(), observed.storage())) {
      throw new IllegalStateException("Insufficient storage headroom before " + phase);
    }
    pending = new Work(phase, observed, policy);
    return pending;
  }

  private void initializeIfAbsent(Sample observed) {
    if (initial == null) {
      final long cap = Math.multiplyExact(DIAGNOSTIC_SEGMENTS, observed.segmentBytes());
      final long reserve = Math.multiplyExact(MAINTENANCE_SEGMENTS, observed.segmentBytes());
      if (observed.storage().availableBytes() <= Math.addExact(cap, reserve)) {
        throw new IllegalStateException("Insufficient initial diagnostic storage headroom");
      }
      initial = observed;
    }
  }

  /** Verifies observed growth before permitting the next bounded work interval. */
  Sample after(Work work) throws Exception {
    if (pending == null || !pending.equals(work)) {
      throw new IllegalStateException("Storage interval does not match the admitted work");
    }
    final var observed = sample();
    requireSameAllocationUnits(observed);
    if (!work.policy().within(initial.storage(), work.before().storage(), observed.storage())) {
      throw new IllegalStateException(
          "Observed storage growth exceeded allowance after " + work.phase());
    }
    pending = null;
    return observed;
  }

  /** Derives the warning/action interval from the actual healthy and interrupted work. */
  void calibrate(
      Sample healthyBefore, Sample healthyAfter, Sample outageBefore, Sample outageAfter) {
    if (initial == null || pending != null || budget != null) {
      throw new IllegalStateException("Storage calibration requires completed initial work");
    }
    for (var sample : List.of(healthyBefore, healthyAfter, outageBefore, outageAfter)) {
      requireSameAllocationUnits(sample);
    }
    budget = Budget.measured(healthyBefore, healthyAfter, outageBefore, outageAfter);
  }

  Budget budget() {
    if (budget == null) {
      throw new IllegalStateException("Storage budget has not been calibrated");
    }
    return budget;
  }

  private void requireSameAllocationUnits(Sample sample) {
    if (initial.segmentBytes() != sample.segmentBytes()
        || initial.blockBytes() != sample.blockBytes()) {
      throw new IllegalStateException(
          "PostgreSQL allocation units changed during pressure experiment");
    }
  }

  record SlotFact(
      String name,
      boolean active,
      String restartLsn,
      String confirmedFlushLsn,
      Long restartLagBytes,
      Long confirmedLagBytes,
      String walStatus,
      String invalidationReason) {}

  record Storage(
      long walPositionBytes,
      long walFileBytes,
      long walAllocatedBytes,
      long outboxBytes,
      long availableBytes) {
    long growthFrom(Storage previous) {
      final long allocated = Math.max(0, walAllocatedBytes - previous.walAllocatedBytes);
      final long files = Math.max(0, walFileBytes - previous.walFileBytes);
      final long relation = Math.max(0, outboxBytes - previous.outboxBytes);
      return Math.max(
          Math.max(0, walPositionBytes - previous.walPositionBytes),
          Math.max(
              Math.max(0, previous.availableBytes - availableBytes),
              Math.addExact(Math.max(allocated, files), relation)));
    }
  }

  record Sample(
      String startedAt,
      String observedAt,
      Storage storage,
      long segmentBytes,
      long blockBytes,
      long outboxRows,
      List<SlotFact> slots,
      List<String> segments) {
    Sample {
      if (segmentBytes <= 0 || blockBytes <= 0 || outboxRows < 0) {
        throw new IllegalArgumentException("Invalid PostgreSQL sample");
      }
      slots = List.copyOf(slots);
      segments = List.copyOf(segments);
    }

    SlotFact slot(String name) {
      return slots.stream().filter(slot -> name.equals(slot.name())).findFirst().orElseThrow();
    }

    /** Uses the oldest slot's restart position rather than summing overlapping retention. */
    long oldestRestartLagBytes() {
      return slots.stream()
          .map(SlotFact::restartLagBytes)
          .filter(java.util.Objects::nonNull)
          .mapToLong(Long::longValue)
          .max()
          .orElse(0);
    }
  }

  record Policy(long capBytes, long reserveBytes, long allowanceBytes) {
    Policy {
      if (capBytes <= 0 || reserveBytes <= 0 || allowanceBytes <= 0 || allowanceBytes > capBytes) {
        throw new IllegalArgumentException("Invalid diagnostic storage policy");
      }
    }

    boolean admits(Storage initial, Storage current) {
      return current.walPositionBytes() >= initial.walPositionBytes()
          && current.growthFrom(initial) <= capBytes - allowanceBytes
          && current.availableBytes() > reserveBytes
          && current.availableBytes() - reserveBytes > allowanceBytes;
    }

    boolean within(Storage initial, Storage before, Storage after) {
      return after.walPositionBytes() >= before.walPositionBytes()
          && after.walPositionBytes() >= initial.walPositionBytes()
          && after.growthFrom(initial) <= capBytes
          && after.growthFrom(before) <= allowanceBytes
          && after.availableBytes() > reserveBytes;
    }
  }

  record Work(String phase, Sample before, Policy policy) {}

  enum Decision {
    CONTINUE,
    WARN,
    PROTECT
  }

  record Budget(
      long warnWalBytes,
      long actionWalBytes,
      long warnRows,
      long actionRows,
      long warnOutboxBytes,
      long actionOutboxBytes,
      long reserveBytes,
      long nextIntervalBytes) {
    static Budget measured(
        Sample healthyBefore, Sample healthyAfter, Sample outageBefore, Sample outageAfter) {
      final long baselineWal = outageBefore.slot(MARKET_DATA_SLOT).restartLagBytes();
      final long warningWal = outageAfter.slot(MARKET_DATA_SLOT).restartLagBytes();
      final long walStep = warningWal - baselineWal;
      final long rowStep = outageAfter.outboxRows() - outageBefore.outboxRows();
      if (walStep <= 0 || rowStep <= 0) {
        throw new IllegalArgumentException(
            "Calibration must observe retained WAL and outbox growth");
      }
      final long segment = outageBefore.segmentBytes();
      final long outboxStep =
          Math.max(
              outageBefore.blockBytes(),
              outageAfter.storage().outboxBytes() - outageBefore.storage().outboxBytes());
      final long warnOutbox =
          Math.max(
              outageAfter.storage().outboxBytes(),
              Math.addExact(outageBefore.storage().outboxBytes(), outboxStep));
      final long reserve =
          Math.addExact(
              Math.multiplyExact(MAINTENANCE_SEGMENTS, segment),
              healthyAfter.storage().growthFrom(healthyBefore.storage()));
      final long next =
          Math.addExact(
              segment,
              Math.max(outboxStep, outageAfter.storage().growthFrom(outageBefore.storage())));
      return new Budget(
          warningWal,
          Math.addExact(warningWal, walStep),
          outageAfter.outboxRows(),
          Math.addExact(outageAfter.outboxRows(), rowStep),
          warnOutbox,
          Math.addExact(warnOutbox, outboxStep),
          reserve,
          next);
    }

    Decision assess(Sample sample) {
      final long retained = sample.slot(MARKET_DATA_SLOT).restartLagBytes();
      final long bytes = sample.storage().outboxBytes();
      if (retained >= actionWalBytes
          || sample.outboxRows() >= actionRows
          || bytes >= actionOutboxBytes
          || sample.storage().availableBytes() <= reserveBytes
          || sample.storage().availableBytes() - reserveBytes <= nextIntervalBytes) {
        return Decision.PROTECT;
      }
      if (retained >= warnWalBytes || sample.outboxRows() >= warnRows || bytes >= warnOutboxBytes) {
        return Decision.WARN;
      }
      return Decision.CONTINUE;
    }
  }
}
