package com.simplematch.tools.dependencies;

import static com.simplematch.tools.dependencies.MarketDataCdcPublication.OUTBOX;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Scanner;
import org.springframework.jdbc.core.JdbcTemplate;

/** Prospective diagnostic headroom checks; not a production quota or a concurrent-writer lock. */
final class MarketDataCdcStorageGuard {
  private final CdcEnvironment environment;
  private final JdbcTemplate jdbc;
  private final CdcRunEvidence evidence;
  private final ObjectMapper mapper = new ObjectMapper();
  private Storage initial;
  private long cap;
  private long maintenanceAllowance;
  private long reserve;
  private long intervalAllowance;

  MarketDataCdcStorageGuard(
      CdcEnvironment environment, JdbcTemplate jdbc, CdcRunEvidence evidence) {
    this.environment = environment;
    this.jdbc = jdbc;
    this.evidence = evidence;
  }

  void useMeasuredBudget(long measuredReserve, long measuredInterval) {
    assertTrue(measuredReserve > 0 && measuredInterval > 0);
    reserve = Math.max(reserve, measuredReserve);
    intervalAllowance = measuredInterval;
  }

  Work before(String phase, boolean maintenance) throws Exception {
    final var observed = read();
    if (initial == null) {
      initial = observed;
      final long segment = jdbc.queryForObject(
          "SELECT pg_size_bytes(current_setting('wal_segment_size'))", Long.class);
      assertTrue(segment > 0);
      // The earlier bounded diagnostic used at most 16 WAL segments. This is an experiment
      // abort ceiling, not an estimated production allocation or alert threshold.
      cap = Math.multiplyExact(16L, segment);
      maintenanceAllowance = Math.multiplyExact(2L, segment);
      reserve = maintenanceAllowance;
      intervalAllowance = maintenanceAllowance;
      assertTrue(observed.availableBytes() > Math.addExact(cap, reserve),
          "Insufficient initial headroom for the bounded diagnostic");
    }
    final long allowance = maintenance ? Math.max(maintenanceAllowance, intervalAllowance)
        : intervalAllowance;
    final var policy = new Policy(cap, reserve, allowance);
    final boolean admitted = policy.admits(initial, observed);
    evidence.recoveryPhase("storage_before_" + phase, mapper.createObjectNode()
        .put("admitted", admitted).set("observation", mapper.valueToTree(observed)));
    evidence.recoveryPhase("storage_policy_" + phase, mapper.valueToTree(policy));
    assertTrue(admitted, "Storage guard rejected work before " + phase);
    return new Work(phase, observed, policy);
  }

  void after(Work work) throws Exception {
    final var observed = read();
    final boolean within = work.policy().within(initial, work.before(), observed);
    final var result = mapper.createObjectNode().put("within_allowance", within)
        .put("interval_growth_bytes", observed.growthFrom(work.before()))
        .put("total_growth_bytes", observed.growthFrom(initial));
    result.set("observation", mapper.valueToTree(observed));
    evidence.recoveryPhase("storage_after_" + work.phase(), result);
    assertTrue(within, "Storage observation exceeded bounded allowance after " + work.phase());
  }

  void run(String phase, boolean maintenance, CheckedAction action) throws Exception {
    final var work = before(phase, maintenance);
    action.run();
    after(work);
  }

  private Storage read() throws Exception {
    final String data =
        jdbc.queryForObject("SELECT current_setting('data_directory')", String.class);
    final var disk = environment.postgres.execInContainer("df", "-B1", data);
    final var allocated = environment.postgres.execInContainer("du", "-s", "-B1", data + "/pg_wal");
    assertEquals(0, disk.getExitCode());
    assertEquals(0, allocated.getExitCode());
    return new Storage(jdbc.queryForObject(
        "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'0/0')::bigint", Long.class),
        jdbc.queryForObject("SELECT coalesce(sum(size),0)::bigint FROM pg_ls_waldir() "
            + "WHERE name ~ '^[0-9A-F]{24}$'", Long.class),
        number(allocated.getStdout(), 0),
        jdbc.queryForObject("SELECT pg_total_relation_size(?::regclass)", Long.class, OUTBOX),
        number(disk.getStdout().lines().toList().getLast(), 3));
  }

  private static long number(String line, int field) {
    try (var scanner = new Scanner(line)) {
      for (int i = 0; i < field; i++) {
        scanner.next();
      }
      return scanner.nextLong();
    }
  }

  record Storage(long walPositionBytes, long walFileBytes, long walAllocatedBytes,
      long outboxBytes, long availableBytes) {
    /** Tracks attributable WAL/outbox growth; free space is a separate absolute safety fence. */
    long growthFrom(Storage previous) {
      final long relationGrowth = Math.max(0, outboxBytes - previous.outboxBytes);
      final long allocatedGrowth = Math.max(0, walAllocatedBytes - previous.walAllocatedBytes);
      final long fileGrowth = Math.max(0, walFileBytes - previous.walFileBytes);
      return Math.max(Math.max(0, walPositionBytes - previous.walPositionBytes),
          Math.addExact(Math.max(allocatedGrowth, fileGrowth), relationGrowth));
    }
  }

  record Policy(long capBytes, long reserveBytes, long allowanceBytes) {
    Policy {
      if (capBytes <= 0 || reserveBytes <= 0 || allowanceBytes <= 0 || allowanceBytes > capBytes) {
        throw new IllegalArgumentException(
            "The storage cap, reserve, and allowance must be positive. Allowance must not exceed"
                + " the cap.");
      }
    }

    boolean admits(Storage initial, Storage current) {
      return current.growthFrom(initial) <= capBytes - allowanceBytes
          && current.availableBytes() > reserveBytes
          && current.availableBytes() - reserveBytes > allowanceBytes;
    }

    boolean within(Storage initial, Storage before, Storage after) {
      return after.growthFrom(initial) <= capBytes
          && after.growthFrom(before) <= allowanceBytes
          && after.availableBytes() > reserveBytes;
    }
  }

  record Work(String phase, Storage before, Policy policy) {}

  @FunctionalInterface
  interface CheckedAction {
    void run() throws Exception;
  }
}
