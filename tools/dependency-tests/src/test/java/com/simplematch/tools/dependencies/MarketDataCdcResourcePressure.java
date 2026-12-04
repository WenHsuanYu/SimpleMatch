package com.simplematch.tools.dependencies;

import static com.simplematch.tools.dependencies.MarketDataCdcPublication.CONNECTOR;
import static com.simplematch.tools.dependencies.MarketDataCdcPublication.OUTBOX;
import static com.simplematch.tools.dependencies.MarketDataCdcPublication.RECOVERY_SLOT;
import static com.simplematch.tools.dependencies.MarketDataCdcPublication.SLOT;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.simplematch.tools.recovery.CdcPublicationVerifier;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Scanner;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.containers.GenericContainer;

/** Measures a bounded shared-dependency pressure experiment, not a deployed storage controller. */
final class MarketDataCdcResourcePressure implements AutoCloseable {
  static final int BATCH_SIZE = 8;
  private final CdcEnvironment environment;
  private final JdbcTemplate jdbc;
  private final CdcRunEvidence evidence;
  private final CdcOutbox outbox;
  private final KafkaPublication critical;
  private final CdcConnect criticalConnect;
  private final ObjectMapper mapper = new ObjectMapper();
  private final Map<CdcOwner, JsonNode> criticalConfigurations = new EnumMap<>(CdcOwner.class);
  private Sample healthyBefore;
  private Sample healthyAfter;
  private Sample outageBaseline;
  private Sample actionSample;
  private Budget budget;
  private final MarketDataCdcStorageGuard storageGuard;

  MarketDataCdcResourcePressure(CdcEnvironment environment, JdbcTemplate jdbc,
      CdcRunEvidence evidence) {
    this.environment = environment;
    this.jdbc = jdbc;
    this.evidence = evidence;
    outbox = new CdcOutbox(environment.database);
    criticalConnect = environment.criticalConnect();
    critical = new KafkaPublication(environment.bootstrap());
    storageGuard = new MarketDataCdcStorageGuard(environment, jdbc, evidence);
  }

  /** Proves distinct live capture identities on the same PostgreSQL and Kafka instances. */
  void requireTopology() throws Exception {
    assertEquals(Set.of(CONNECTOR), environment.connect.connectorNames());
    assertEquals(Set.of(CdcOwner.RISK.connector(), CdcOwner.ACCOUNT.connector()),
        criticalConnect.connectorNames());
    assertEquals(List.of("account_service_outbox", SLOT, "risk_service_outbox"),
        jdbc.queryForList("SELECT slot_name FROM pg_replication_slots WHERE database = "
            + "current_database() ORDER BY slot_name", String.class));
    final var result = environment.criticalWorker().execInContainer("grep", "-E",
        "^(group.id|config.storage.topic|offset.storage.topic|status.storage.topic)=",
        "/kafka/config/connect-distributed.properties");
    assertEquals(0, result.getExitCode());
    assertEquals(Set.of("group.id=s2-" + environment.runId, "config.storage.topic=s2-config",
        "offset.storage.topic=s2-offsets", "status.storage.topic=s2-status"),
        Set.copyOf(result.getStdout().lines().toList()));
    final var topology =
        mapper.createObjectNode().put("critical_worker_configuration", result.getStdout());
    final var configs = topology.putObject("critical_connectors");
    for (CdcOwner owner : CdcOwner.values()) {
      critical.assertTopology(owner, environment.replication);
      final var config = criticalConnect.captureConfiguration(owner.connector());
      final String slot = owner.schema() + "_outbox";
      final String publication = "dbz_" + slot;
      assertEquals(slot, config.path("slot.name").asText());
      assertEquals(publication, config.path("publication.name").asText());
      assertEquals("simplematch-" + owner.service, config.path("topic.prefix").asText());
      assertEquals(List.of(owner.schema() + ".outbox"), jdbc.queryForList(
          "SELECT schemaname || '.' || tablename FROM pg_publication_tables WHERE pubname = ?",
          String.class, publication));
      criticalConfigurations.put(owner, config);
      configs.set(owner.name(), config);
    }
    try (var admin = Admin.create(Map.of("bootstrap.servers", environment.bootstrap()))) {
      final var names = Set.of("s2-config", "s2-offsets", "s2-status",
          "simplematch-market-data-connect-configs", "simplematch-market-data-connect-offsets",
          "simplematch-market-data-connect-status");
      final var topics = admin.describeTopics(names).allTopicNames().get(10, TimeUnit.SECONDS);
      assertEquals(names, topics.keySet());
      final var replicas = topology.putObject("internal_topic_replicas");
      for (var topic : topics.values()) {
        replicas.set(topic.name(), mapper.valueToTree(topic.partitions().stream()
            .map(p -> p.replicas().size()).toList()));
      }
      evidence.recoveryPhase("resource_topology", topology);
      for (var topic : topics.values()) {
        assertTrue(
            topic.partitions().stream()
                .allMatch(p -> p.replicas().size() == environment.replication),
            "Unexpected replication factor for " + topic.name());
      }
      topology.set("internal_topics", mapper.valueToTree(names.stream().sorted().toList()));
    }
    evidence.recoveryPhase("resource_topology", topology);
  }

  void healthyBaseline(long committed, long delivered) throws Exception {
    criticalPulse("baseline");
    healthyBefore = sample("resource_healthy_before", committed, delivered);
    criticalPulse("calibration");
    healthyAfter = sample("resource_healthy_after", committed, delivered);
  }

  void beginOutage(long committed, long delivered) throws Exception {
    outageBaseline = sample("resource_outage_baseline", committed, delivered);
    assertFalse(outageBaseline.slot(SLOT).active());
  }

  /** Derives the next bounded work interval from measured outage and healthy critical work. */
  void calibrate(long committed, long delivered) throws Exception {
    criticalPulse("outage_calibration");
    final var first = sample("resource_warning_sample", committed, delivered);
    final long segment =
        jdbc.queryForObject(
            "SELECT pg_size_bytes(current_setting('wal_segment_size'))", Long.class);
    final long block =
        jdbc.queryForObject("SELECT current_setting('block_size')::bigint", Long.class);
    budget = Budget.measured(outageBaseline, first, healthyBefore, healthyAfter, segment, block);
    assertEquals(Decision.CONTINUE, budget.assess(outageBaseline));
    assertEquals(Decision.WARN, budget.assess(first));
    budget.requireSafe(first);
    evidence.recoveryPhase("resource_budget", mapper.valueToTree(budget));
    evidence.recoveryPhase(
        "resource_warning", mapper.createObjectNode().put("decision", Decision.WARN.name()));
    storageGuard.useMeasuredBudget(budget.reserveBytes(), budget.nextIntervalBytes());
  }

  void reachAction(long committed, long delivered) throws Exception {
    criticalPulse("outage_action");
    actionSample = sample("resource_action_sample", committed, delivered);
    assertEquals(Decision.PROTECT, budget.assess(actionSample));
    budget.requireSafe(actionSample);
    evidence.recoveryPhase(
        "resource_action", mapper.createObjectNode().put("decision", Decision.PROTECT.name()));
  }

  /** Called only under the existing T06 writer fence in the explicitly owned fault test. */
  void protect(long committed, long delivered) throws Exception {
    assertEquals(Decision.PROTECT, budget.assess(actionSample));
    environment.connect.requireStopped(CONNECTOR);
    criticalPulse("protected_before_loss");
    final var fenced = sample("resource_fenced", committed, delivered);
    requireSameOutbox(actionSample, fenced);
    assertTrue(fenced.slot(SLOT).retainedBytes() > actionSample.slot(SLOT).retainedBytes(),
        "Stopping Market Data writes alone must not be confused with releasing retained WAL");
    budget.requireSafe(fenced);
    // One explicit segment switch is test instrumentation, not application workload or a WAL limit.
    final String oldSegment = fenced.slot(SLOT).restartSegment();
    storageGuard.run("wal_segment_switch", true,
        () -> jdbc.queryForObject("SELECT pg_switch_wal()::text", String.class));
    criticalPulse("protected_after_segment_switch");
    awaitCriticalPast(oldSegment, committed, delivered);
    checkpoint("before_explicit_loss");
    final var before = sample("resource_before_explicit_loss", committed, delivered);
    requireSameOutbox(fenced, before);
    assertTrue(before.segments().contains(oldSegment));
    assertEquals(oldSegment, before.slot(SLOT).restartSegment());
    budget.requireSafe(before);
    // Explicit disposable fault injection: never a production or automatic deletion policy.
    storageGuard.run("explicit_disposable_loss", true, environment::simulateMarketDataSlotLoss);
    checkpoint("after_explicit_loss");
    final var released = sample("resource_retention_released", committed, delivered);
    assertFalse(
        released.segments().contains(oldSegment), "Original retained WAL segment was not recycled");
    assertFalse(released.slots().stream().anyMatch(slot -> SLOT.equals(slot.name())));
    requireSameOutbox(before, released);
    criticalPulse("protected_after_loss");
    final var continued = sample("resource_protected_critical_progress", committed, delivered);
    requireSameOutbox(released, continued);
    assertFalse(continued.segments().contains(oldSegment));
    budget.requireSafe(continued);
  }

  void recovered(long committed, long delivered) throws Exception {
    criticalPulse("recovered");
    final var sample = sample("resource_recovered", committed, delivered);
    assertEquals(0L, sample.publicationLag());
    assertTrue(sample.slot(RECOVERY_SLOT).active());
    assertFalse(sample.slots().stream().anyMatch(slot -> SLOT.equals(slot.name())));
    for (CdcOwner owner : CdcOwner.values()) {
      assertEquals(
          criticalConfigurations.get(owner),
          criticalConnect.captureConfiguration(owner.connector()));
    }
    budget.requireSafe(sample);
  }

  private void awaitCriticalPast(String segment, long committed, long delivered) throws Exception {
    final var flush = environment.criticalWorker().execInContainer("grep", "-E",
        "^offset.flush.interval.ms=", "/kafka/config/connect-distributed.properties");
    assertEquals(0, flush.getExitCode());
    final String setting = flush.getStdout().strip();
    assertTrue(setting.startsWith("offset.flush.interval.ms="));
    final long flushMillis = Long.parseLong(setting.substring(setting.indexOf('=') + 1));
    assertEquals(60000L, flushMillis, "Preserve the critical fixture's offset flush interval");
    // Logical decoding restart_lsn can lag confirmed_flush_lsn by a flush cycle.
    // Observe two complete cycles plus one cycle of scheduling margin, without changing settings.
    final long waitMillis = Math.multiplyExact(3L, flushMillis);
    final var deadline = Instant.now().plusMillis(waitMillis);
    evidence.recoveryPhase("resource_critical_restart_budget", mapper.createObjectNode()
        .put("offset_flush_interval_ms", flushMillis).put("wait_budget_ms", waitMillis));
    int attempt = 0;
    while (Instant.now().isBefore(deadline)) {
      final var current = sample("resource_retention_wait_" + attempt, committed, delivered);
      budget.requireSafe(current);
      requireSameOutbox(actionSample, current);
      assertFalse(current.slot(SLOT).active());
      if (criticalPast(current.slots(), segment)) {
        return;
      }
      // The unchanged critical fixture flushes offsets every 60 seconds. Continue real writes
      // and checkpoint; never advance or reset either critical slot administratively.
      Thread.sleep(5000);
      criticalPulse("critical_wal_progress_" + ++attempt);
      checkpoint("critical_wal_progress_" + attempt);
    }
    throw new IllegalStateException("Critical slots did not release the original WAL segment");
  }

  private boolean criticalPast(List<SlotFact> slots, String segment) {
    return Arrays.stream(CdcOwner.values()).allMatch(owner -> slots.stream().anyMatch(
        slot -> slot.name().equals(owner.schema() + "_outbox") && slot.active()
            && slot.restartSegment().compareTo(segment) > 0));
  }

  private void criticalPulse(String phase) throws Exception {
    storageGuard.run("critical_" + phase, false, () -> publishCriticalPulse(phase));
  }

  private void publishCriticalPulse(String phase) throws Exception {
    final var facts = mapper.createObjectNode();
    for (CdcOwner owner : CdcOwner.values()) {
      final var before = critical.baseline(owner);
      final String identity = "resource-" + phase;
      outbox.insert(owner, identity, 1);
      final var probe = outbox.probe(owner, identity, null);
      facts.set(owner.name(), critical.verify(probe, before));
      CdcPublicationVerifier.sameProbe(probe, outbox.probe(owner, identity, null));
      assertEquals(
          criticalConfigurations.get(owner),
          criticalConnect.captureConfiguration(owner.connector()));
    }
    evidence.recoveryPhase("resource_critical_" + phase, facts);
  }

  private void checkpoint(String phase) throws Exception {
    storageGuard.run("checkpoint_" + phase, true, () -> jdbc.execute("CHECKPOINT"));
  }

  MarketDataCdcStorageGuard.Work beforeWork(String phase, boolean maintenance) throws Exception {
    return storageGuard.before(phase, maintenance);
  }

  void afterWork(MarketDataCdcStorageGuard.Work work) throws Exception {
    storageGuard.after(work);
  }

  private Sample sample(String phase, long committed, long delivered) throws Exception {
    final var files =
        jdbc.queryForList(
            "SELECT name FROM pg_ls_waldir() WHERE name ~ '^[0-9A-F]{24}$'", String.class);
    final long bytes =
        jdbc.queryForObject(
            "SELECT coalesce(sum(size),0)::bigint FROM pg_ls_waldir() "
                + "WHERE name ~ '^[0-9A-F]{24}$'",
            Long.class);
    final long position =
        jdbc.queryForObject(
            "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'0/0')::bigint", Long.class);
    final long rows = jdbc.queryForObject("SELECT count(*) FROM " + OUTBOX, Long.class);
    assertEquals(committed, rows);
    final long relation =
        jdbc.queryForObject("SELECT pg_total_relation_size(?::regclass)", Long.class, OUTBOX);
    final var disk = environment.postgres.execInContainer("df", "-B1", "/var/lib/postgresql");
    assertEquals(0, disk.getExitCode());
    final long free = numericField(disk.getStdout().lines().toList().getLast(), 3);
    final var runtime = new LinkedHashMap<String, RuntimeUsage>();
    final var containers = new ArrayList<GenericContainer<?>>();
    containers.add(environment.postgres);
    containers.addAll(environment.brokers);
    containers.addAll(environment.allWorkers());
    for (var container : containers) {
      runtime.put(container.getContainerId(), usage(container));
    }
    final var value = new Sample(Instant.now().toString(), position, bytes, free, rows, relation,
        committed - delivered, slots(), List.copyOf(files), Map.copyOf(runtime));
    evidence.recoveryPhase(phase, mapper.valueToTree(value));
    return value;
  }

  private List<SlotFact> slots() {
    return jdbc.query(
        """
        SELECT slot_name, active, pg_walfile_name(restart_lsn),
          pg_wal_lsn_diff(pg_current_wal_insert_lsn(),restart_lsn)::bigint,
          pg_wal_lsn_diff(pg_current_wal_insert_lsn(),confirmed_flush_lsn)::bigint, wal_status,
          restart_lsn::text, confirmed_flush_lsn::text
        FROM pg_replication_slots ORDER BY slot_name
        """,
        (row, ignored) ->
            new SlotFact(
                row.getString(1),
                row.getBoolean(2),
                row.getString(3),
                row.getLong(4),
                row.getLong(5),
                row.getString(6),
                row.getString(7),
                row.getString(8)));
  }

  /** Cgroup CPU/memory and summed process VmRSS; shared pages can be counted more than once. */
  private RuntimeUsage usage(GenericContainer<?> container) throws Exception {
    assertTrue(environment.process(container).running());
    final var result = container.execInContainer("sh", "-c", "cat /sys/fs/cgroup/memory.current; "
        + "grep '^usage_usec ' /sys/fs/cgroup/cpu.stat; "
        + "for f in /proc/[0-9]*/status; do grep '^VmRSS:' \"$f\" 2>/dev/null || true; done");
    assertEquals(0, result.getExitCode());
    final var lines = result.getStdout().lines().toList();
    assertTrue(lines.size() >= 3 && lines.get(1).startsWith("usage_usec "));
    final long rss = lines.stream().skip(2).filter(line -> line.startsWith("VmRSS:"))
        .mapToLong(line -> Math.multiplyExact(numericField(line, 1), 1024L)).sum();
    assertTrue(rss > 0);
    return new RuntimeUsage(Long.parseLong(lines.getFirst()),
        numericField(lines.get(1), 1), rss);
  }

  private static long numericField(String line, int field) {
    try (var scanner = new Scanner(line)) {
      for (int i = 0; i < field; i++) {
        assertTrue(scanner.hasNext(), "The resource measurement has fewer fields than expected");
        scanner.next();
      }
      assertTrue(scanner.hasNextLong(),
          "The resource measurement field is missing or is not an integer");
      return scanner.nextLong();
    }
  }

  private static void requireSameOutbox(Sample before, Sample after) {
    assertEquals(before.outboxRows(), after.outboxRows());
    assertEquals(before.outboxBytes(), after.outboxBytes());
  }

  @Override
  public void close() {
    critical.close();
  }

  record SlotFact(String name, boolean active, String restartSegment, long retainedBytes,
      long confirmedLagBytes, String walStatus, String restartLsn, String confirmedFlushLsn) {}

  record RuntimeUsage(long cgroupMemoryBytes, long cpuUsageMicros, long summedProcessRssBytes) {}

  record Sample(String observedAt, long walPositionBytes, long physicalWalBytes,
      long filesystemAvailableBytes, long outboxRows, long outboxBytes, long publicationLag,
      List<SlotFact> slots, List<String> segments, Map<String, RuntimeUsage> runtime) {
    SlotFact slot(String name) {
      return slots.stream().filter(slot -> name.equals(slot.name())).findFirst().orElseThrow();
    }
  }

  enum Decision { CONTINUE, WARN, PROTECT }

  /** Two measured work intervals, plus independent physical storage reserve. Not a deployed SLO. */
  record Budget(long warnWalBytes, long actionWalBytes, long warnRows, long actionRows,
      long warnOutboxBytes, long actionOutboxBytes, long reserveBytes, long nextIntervalBytes) {
    static Budget measured(Sample baseline, Sample first, Sample healthyBefore, Sample healthyAfter,
        long segment, long block) {
      final long wal = first.slot(SLOT).retainedBytes();
      final long walStep = wal - baseline.slot(SLOT).retainedBytes();
      final long rows = first.outboxRows() - baseline.outboxRows();
      final long outboxStep = Math.max(block, first.outboxBytes() - baseline.outboxBytes());
      assertTrue(walStep > 0 && rows > 0 && segment > 0 && block > 0);
      final long criticalGrowth =
          Math.max(
              healthyAfter.walPositionBytes() - healthyBefore.walPositionBytes(),
              Math.max(
                  0,
                  healthyBefore.filesystemAvailableBytes()
                      - healthyAfter.filesystemAvailableBytes()));
      final long reserve = Math.addExact(Math.multiplyExact(2, segment), criticalGrowth);
      final long next =
          Math.addExact(
              segment,
              Math.max(
                  Math.max(
                      0, baseline.filesystemAvailableBytes() - first.filesystemAvailableBytes()),
                  Math.addExact(
                      Math.max(0, first.physicalWalBytes() - baseline.physicalWalBytes()),
                      outboxStep)));
      final long warnOutbox = Math.max(first.outboxBytes(),
          Math.addExact(baseline.outboxBytes(), outboxStep));
      return new Budget(wal, Math.addExact(wal, walStep), first.outboxRows(),
          Math.addExact(first.outboxRows(), rows), warnOutbox,
          Math.addExact(warnOutbox, outboxStep), reserve, next);
    }

    Decision assess(Sample sample) {
      final long retained = sample.slot(SLOT).retainedBytes();
      if (retained >= actionWalBytes || sample.outboxRows() >= actionRows
          || sample.outboxBytes() >= actionOutboxBytes || !safe(sample)) {
        return Decision.PROTECT;
      }
      if (retained >= warnWalBytes || sample.outboxRows() >= warnRows
          || sample.outboxBytes() >= warnOutboxBytes) {
        return Decision.WARN;
      }
      return Decision.CONTINUE;
    }

    private boolean safe(Sample sample) {
      return sample.filesystemAvailableBytes() > reserveBytes
          && sample.filesystemAvailableBytes() - reserveBytes > nextIntervalBytes;
    }

    void requireSafe(Sample sample) {
      assertTrue(
          safe(sample),
          "Measured shared-storage reserve is insufficient for the next bounded interval");
    }
  }
}
