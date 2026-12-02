package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.simplematch.marketreference.MatchingTopologyProfile;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Verifies the bounded, run-owned Market Data pressure recovery. */
final class KubernetesMarketDataPressureRecovery {
  private static final String PROJECTION = "market-data-projection";
  private static final String ORIGINAL = "market-data-projection-outbox";
  private static final String RECOVERY = ORIGINAL + "-recovery";
  private static final String SLOT = "market_data_projection_outbox";
  private static final String NEW_SLOT = SLOT + "_recovery";
  private static final String PREFIX = "simplematch-market-data-projection";
  private static final Duration OBSERVATION = Duration.ofMinutes(3);
  private final KubernetesScenarioTarget target;
  private final KubernetesPostgres postgres;
  private final KubernetesOwnership ownership;
  private final BoundedCommand docker;
  private final KubernetesMarketDataWriterFence writerFence;
  private final KubernetesMarketDataRecoveryKafka kafka;
  private final MatchingTopologyProfile profile;
  private final KubernetesMarketDataRecoveryOwnership owner;
  private final KubernetesMarketDataRecoveryConnector connector;
  private final KubernetesMarketDataSlotMonitor slots;
  private final KubernetesMarketDataRecoveryIntents intentsSource;
  private final ObjectMapper json = new ObjectMapper();
  private State state = State.INITIAL;
  private JsonNode oldConfig;
  private JsonNode oldOffsets;
  private Map<Integer, Long> oldBoundary;
  private Map<Integer, Long> recoveryBoundary;
  private Map<String, Intent> baseline;
  private Map<String, Intent> retained;
  private List<KubernetesMarketDataWriterFence.Task> oldTasks;
  private String projectionUid;
  private int replicas;
  private long handoffFence;

  private enum State {
    INITIAL,
    STOPPED,
    FENCED,
    RETIRED,
    CAPTURED,
    RESUMED,
    COMPLETE
  }

  KubernetesMarketDataPressureRecovery(KubernetesBusinessEnvironment.PublicOrder context)
      throws Exception {
    profile = KubernetesExpectedTopology.from(context);
    target = context.target();
    ownership =
        KubernetesOwnership.read(
            target.run().evidence().resolve("ownership.json"), context.settings().coordination());
    assertEquals(target.run().runId(), ownership.runId());
    assertEquals(target.namespace(), ownership.namespace());
    assertEquals(
        KindMode.DISPOSABLE, ownership.mode(), "Pressure retirement requires a disposable cluster");
    assertEquals(KindMode.DISPOSABLE.cluster(target.run().runId()), ownership.cluster().name());
    assertTrue(ownership.cluster().created() && ownership.cluster().prepared());
    owner = new KubernetesMarketDataRecoveryOwnership(target, ownership);
    docker = ownership.docker().context().commands(context.settings().root());
    ownership.docker().requireCurrent(docker);
    owner.requireNamespace();
    owner.requireConnectIsolation();
    postgres = new KubernetesPostgres(target);
    writerFence = new KubernetesMarketDataWriterFence(target, ownership, docker, owner, postgres);
    slots = new KubernetesMarketDataSlotMonitor(postgres);
    intentsSource = new KubernetesMarketDataRecoveryIntents(postgres);
    connector = new KubernetesMarketDataRecoveryConnector(target, owner);
    kafka = new KubernetesMarketDataRecoveryKafka(target, owner::broker, profile);
  }

  /** Establishes a complete baseline, then stops only the original Market Data capture. */
  void stopCapture() throws Exception {
    requireState(State.INITIAL);
    owner.requireNamespace();
    oldConfig = connector.captureConfig(owner.connectPods().getFirst(), ORIGINAL);
    connector.requireCaptureIdentity(oldConfig, SLOT, PREFIX, "no_data");
    final var baselineObservation =
        kafka.awaitStableCoverage(Map.of(), false, intentsSource::snapshot);
    baseline = baselineObservation.intents();
    final var baselineBoundary = baselineObservation.end();
    assertTrue(slots.streaming(SLOT), "Original capture must have an active streaming baseline");
    final var initial = connector.offsets(owner.connectPods().getFirst(), ORIGINAL);
    connector.requireCheckpoint(initial, PREFIX);
    owner.save(
        "baseline", Map.of("intents", baseline, "end", baselineBoundary, "offsets", initial));
    connector.rest(owner.connectPods().getFirst(), "PUT", ORIGINAL, "/stop", "");
    await(() -> connector.stopped() && !slots.slot(SLOT).path("active").asBoolean());
    oldOffsets = connector.offsets(owner.connectPods().getFirst(), ORIGINAL);
    connector.requireCheckpoint(oldOffsets, PREFIX);
    assertTrue(
        oldOffsets.get(0).path("offset").path("lsn_proc").asLong()
            >= initial.get(0).path("offset").path("lsn_proc").asLong());
    oldBoundary = kafka.endOffsets("latest");
    requireOldStopped();
    final var stoppedIntents = intentsSource.snapshot();
    KubernetesMarketDataRecoveryKafka.requireRetained(baseline, stoppedIntents);
    KubernetesMarketDataPublicationOracle.requireCoverage(
        baseline,
        kafka.scan(stoppedIntents, oldBoundary).stream()
            .filter(record -> baseline.containsKey(record.id()))
            .toList(),
        kafka.zeroBoundary(), profile);
    baseline = stoppedIntents;
    owner.save(
        "capture-stopped",
        Map.of(
            "configuration",
            oldConfig,
            "offsets",
            oldOffsets,
            "end",
            oldBoundary,
            "slot",
            slots.slot(SLOT)));
    state = State.STOPPED;
  }

  /**
   * Scales every projection replica to zero and proves physical termination across all owned nodes.
   */
  void fenceWriters() throws Exception {
    requireState(State.STOPPED);
    requireOldStopped();
    final var deployment = owner.deployment(PROJECTION);
    projectionUid = deployment.path("metadata").path("uid").asText();
    replicas = deployment.path("spec").path("replicas").asInt(-1);
    assertTrue(replicas > 0, "Expected live projection writers");
    final var pods = owner.pods(PROJECTION);
    assertEquals(replicas, pods.size(), "All original projection replicas must be identified");
    final var tasks = new ArrayList<KubernetesMarketDataWriterFence.Task>();
    for (var pod : pods) {
      tasks.add(writerFence.captureTask(pod));
    }
    oldTasks = List.copyOf(tasks);
    owner.save("writer-processes-before", oldTasks);
    target.client().run("", "scale", "deployment/" + PROJECTION, "--replicas=0");
    await(() -> writerFence.fenced(projectionUid, oldTasks));
    writerFence.requireFenced(projectionUid, oldTasks);
    retained = intentsSource.snapshot();
    KubernetesMarketDataRecoveryKafka.requireRetained(baseline, retained);
    assertTrue(retained.size() > baseline.size(), "No committed outage intents");
    assertEquals(
        oldBoundary, kafka.endOffsets("latest"), "Stopped capture published during outage");
    final var records = kafka.scan(retained, oldBoundary);
    assertTrue(
        records.stream().map(Publication::id).distinct().count() < retained.size(),
        "Outage did not leave undelivered intents");
    owner.save(
        "writer-fence",
        Map.of(
            "replicas",
            replicas,
            "terminated",
            oldTasks,
            "retained",
            retained,
            "oldOutputBoundary",
            oldBoundary,
            "oldPublications",
            records));
    state = State.FENCED;
  }

  /** Explicit fixture-only retirement, never a normal-resume or automated deletion policy. */
  void retireSlot() throws Exception {
    requireState(State.FENCED);
    writerFence.requireFenced(projectionUid, oldTasks);
    requireOldStopped();
    assertEquals(retained, intentsSource.snapshot());
    assertEquals(oldBoundary, kafka.endOffsets("latest"));
    final var previous = slots.slot(SLOT);
    assertFalse(previous.path("active").asBoolean());
    assertEquals("pgoutput", previous.path("plugin").asText());
    assertEquals("simplematch", previous.path("database").asText());
    final String criticalPast =
        postgres
            .execute(
                """
                SELECT count(*) FROM pg_replication_slots
                WHERE slot_name IN ('risk_service_outbox', 'account_service_outbox')
                  AND active AND restart_lsn IS NOT NULL
                  AND pg_walfile_name(restart_lsn) >
                      (SELECT pg_walfile_name(restart_lsn) FROM pg_replication_slots
                       WHERE slot_name = 'market_data_projection_outbox');
                """,
                Map.of())
            .trim();
    assertEquals("2", criticalPast, "Critical slots must not pin the selected old segment");
    postgres.execute("SELECT pg_drop_replication_slot('market_data_projection_outbox');", Map.of());
    assertTrue(slots.slot(SLOT).isNull(), "Retired slot remains present");
    state = State.RETIRED;
    requireOldStopped();
    writerFence.requireFenced(projectionUid, oldTasks);
    assertEquals(retained, intentsSource.snapshot());
    owner.save(
        "explicit-retirement",
        Map.of("oldSlot", previous, "slotAbsent", true, "retainedIntentCount", retained.size()));
  }

  /**
   * Registers a distinct initial-snapshot generation and requires coverage after the old boundary.
   */
  void recoverRetained() throws Exception {
    requireState(State.RETIRED);
    writerFence.requireFenced(projectionUid, oldTasks);
    requireOldStopped();
    assertEquals(retained, intentsSource.snapshot());
    assertTrue(slots.slot(NEW_SLOT).isNull());
    final var configMap =
        target.client().read("get", "configmap", ORIGINAL + "-connector", "-o", "json");
    owner.requireOwned(configMap);
    final var document =
        (ObjectNode) json.readTree(configMap.required("data").required("connector.json").asText());
    assertEquals(ORIGINAL, document.path("name").asText());
    document.put("name", RECOVERY);
    final var config = (ObjectNode) document.required("config");
    config
        .put("name", RECOVERY)
        .put("slot.name", NEW_SLOT)
        .put("topic.prefix", PREFIX + "-recovery")
        .put("snapshot.mode", "initial")
        .put("publication.autocreate.mode", "disabled");
    final String pod = owner.connectPods().getFirst();
    final var names = json.readTree(connector.connectRest(pod, "GET", "/connectors", "").checked());
    for (var name : names) {
      assertFalse(RECOVERY.equals(name.asText()), "Recovery generation already exists");
    }
    // No retry of an uncertain registration. The outer run must fail closed and retain evidence.
    connector.connectRest(pod, "POST", "/connectors", document.toString()).checked();
    await(() -> connector.running(RECOVERY) && slots.streaming(NEW_SLOT));
    final var actual = connector.captureConfig(owner.connectPods().getFirst(), RECOVERY);
    connector.requireCaptureIdentity(actual, NEW_SLOT, PREFIX + "-recovery", "initial");
    assertEquals("disabled", actual.path("publication.autocreate.mode").asText());
    for (String field : KubernetesMarketDataRecoveryConnector.CAPTURE_FIELDS) {
      if (config.has(field)) {
        assertEquals(config.path(field).asText(), actual.path(field).asText(), field);
      }
    }
    recoveryBoundary =
        kafka.awaitCoverage(
            retained,
            oldBoundary,
            true,
            intentsSource::snapshot,
            () -> {
              writerFence.requireFenced(projectionUid, oldTasks);
              requireOldStopped();
            });
    writerFence.requireFenced(projectionUid, oldTasks);
    requireOldStopped();
    assertEquals(retained, intentsSource.snapshot());
    owner.save(
        "retained-recovery",
        Map.of(
            "configuration",
            actual,
            "slot",
            slots.slot(NEW_SLOT),
            "offsets",
            connector.offsets(owner.connectPods().getFirst(), RECOVERY),
            "end",
            recoveryBoundary,
            "publications",
            kafka.scan(retained, recoveryBoundary)));
    state = State.CAPTURED;
  }

  /** Releases the physical writer fence only after retained-set coverage and active streaming. */
  void resumeWriters() throws Exception {
    requireState(State.CAPTURED);
    writerFence.requireFenced(projectionUid, oldTasks);
    requireOldStopped();
    assertTrue(slots.streaming(NEW_SLOT));
    assertEquals(retained, intentsSource.snapshot());
    handoffFence =
        Long.parseLong(
            postgres
                .execute(
                    "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), '0/0')::bigint;", Map.of())
                .trim());
    target.client().run("", "scale", "deployment/" + PROJECTION, "--replicas=" + replicas);
    await(
        () -> {
          final var deployment = owner.deployment(PROJECTION);
          return projectionUid.equals(deployment.path("metadata").path("uid").asText())
              && deployment.path("spec").path("replicas").asInt(-1) == replicas
              && deployment.path("status").path("readyReplicas").asInt(-1) == replicas
              && deployment.path("status").path("observedGeneration").asLong(-1)
                  >= deployment.path("metadata").path("generation").asLong(Long.MAX_VALUE)
              && owner.pods(PROJECTION).size() == replicas;
        });
    state = State.RESUMED;
  }

  /**
   * Requires post-fence committed writes, a durable new checkpoint and a fresh bounded
   * all-partition scan.
   */
  void verifyHandoff() throws Exception {
    requireState(State.RESUMED);
    await(() -> intentsSource.snapshot().size() > retained.size());
    final var handoff = kafka.awaitStableCoverage(retained, true, intentsSource::snapshot);
    final var expected = handoff.intents();
    KubernetesMarketDataRecoveryKafka.requireRetained(retained, expected);
    final var finalBoundary = handoff.end();
    final long latestTransaction =
        expected.values().stream()
            .filter(i -> !retained.containsKey(i.id()))
            .mapToLong(Intent::transaction)
            .max()
            .orElseThrow();
    await(
        () -> {
          final var checkpoint = connector.offsets(owner.connectPods().getFirst(), RECOVERY);
          if (checkpoint.size() != 1 || !slots.streaming(NEW_SLOT)) {
            return false;
          }
          final var offset = checkpoint.get(0).path("offset");
          return offset.path("txId").asLong(-1) == latestTransaction
              && offset.path("lsn_proc").asLong(-1) > handoffFence
              && offset.path("lsn_commit").asLong(-1) > 0
              && slots.slot(NEW_SLOT).path("confirmedBytes").asLong(-1)
                  >= offset.path("lsn_commit").asLong();
        });
    final var checkpoint = connector.offsets(owner.connectPods().getFirst(), RECOVERY);
    connector.requireCheckpoint(checkpoint, PREFIX + "-recovery");
    final var offset = checkpoint.get(0).path("offset");
    assertEquals(latestTransaction, offset.path("txId").asLong(-1));
    assertTrue(offset.path("lsn_proc").asLong(-1) > handoffFence);
    assertTrue(slots.streaming(NEW_SLOT));
    assertTrue(
        slots.slot(NEW_SLOT).path("confirmedBytes").asLong(-1)
            >= offset.path("lsn_commit").asLong());
    requireOldStopped();
    assertEquals(
        expected, intentsSource.snapshot(), "Intent set changed after final oracle was frozen");
    assertEquals(
        finalBoundary,
        kafka.endOffsets("latest"),
        "Kafka boundary changed after final reconciliation");
    final var observations = kafka.scan(expected, finalBoundary);
    KubernetesMarketDataPublicationOracle.requireCoverage(
        expected, observations, kafka.zeroBoundary(), profile);
    KubernetesMarketDataPublicationOracle.requireCoverage(
        retained,
        observations.stream()
            .filter(record -> record.offset() < recoveryBoundary.get(record.partition()))
            .toList(),
        oldBoundary, profile);
    KubernetesMarketDataPublicationOracle.requireNormalOrder(
        expected, observations, oldBoundary, recoveryBoundary, profile);
    owner.save(
        "streaming-handoff",
        Map.of(
            "checkpoint",
            checkpoint,
            "slot",
            slots.slot(NEW_SLOT),
            "end",
            finalBoundary,
            "intents",
            expected,
            "publications",
            observations));
    state = State.COMPLETE;
  }

  private void requireState(State required) {
    assertEquals(required, state, "Pressure recovery phases must be completed in order");
  }

  private void requireOldStopped() throws Exception {
    assertTrue(connector.stopped(), "Original capture must remain stopped on both workers");
    for (String pod : owner.connectPods()) {
      assertEquals(oldConfig, connector.captureConfig(pod, ORIGINAL));
      assertEquals(oldOffsets, connector.offsets(pod, ORIGINAL));
    }
    final var old = slots.slot(SLOT);
    if (Set.of(State.RETIRED, State.CAPTURED, State.RESUMED, State.COMPLETE).contains(state)) {
      assertTrue(old.isNull(), "Obsolete slot was recreated");
    } else {
      assertFalse(old.isNull(), "Original slot disappeared before controlled retirement");
      assertFalse(old.path("active").asBoolean());
      assertEquals("pgoutput", old.path("plugin").asText());
      assertEquals("simplematch", old.path("database").asText());
      assertTrue(Set.of("reserved", "extended").contains(old.path("walStatus").asText()));
      assertTrue(old.path("invalidationReason").isNull());
      final var checkpoint = oldOffsets.get(0).path("offset");
      assertTrue(old.path("confirmedBytes").asLong(-1) >= checkpoint.path("lsn_commit").asLong());
      assertTrue(
          old.path("restartBytes").asLong(Long.MAX_VALUE) <= checkpoint.path("lsn_proc").asLong());
    }
  }

  private void await(CheckedCondition condition) throws Exception {
    final var budget = OperationBudget.start(OBSERVATION);
    while (!condition.ready()) {
      Thread.sleep(budget.remaining(Duration.ofMillis(500)));
    }
    budget.remaining();
  }

  @FunctionalInterface
  private interface CheckedCondition {
    boolean ready() throws Exception;
  }

  record Intent(
      String id,
      String sourceId,
      String key,
      String payload,
      long sequence,
      long transaction,
      String sourceHash,
      long createdAt) {}

  record Publication(String id, String key, String payload, int partition, long offset) {}
}
