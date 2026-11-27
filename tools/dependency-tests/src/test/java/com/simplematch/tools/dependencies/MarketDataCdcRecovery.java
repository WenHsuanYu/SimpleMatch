package com.simplematch.tools.dependencies;

import static com.simplematch.tools.dependencies.MarketDataCdcPublication.CONNECTOR;
import static com.simplematch.tools.dependencies.MarketDataCdcPublication.OUTBOX;
import static com.simplematch.tools.dependencies.MarketDataCdcPublication.PARTITIONS;
import static com.simplematch.tools.dependencies.MarketDataCdcPublication.PUBLICATION;
import static com.simplematch.tools.dependencies.MarketDataCdcPublication.SLOT;
import static com.simplematch.tools.dependencies.MarketDataCdcPublication.SOURCE_TOPIC;
import static com.simplematch.tools.dependencies.MarketDataCdcPublication.TOPIC;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventTransportValidator;
import com.simplematch.marketdataprojection.runtime.MarketDataProjectionApplicationService;
import com.simplematch.tools.dependencies.MarketDataCdcPublication.Input;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.utils.Utils;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.containers.GenericContainer;

/** Drives valid-WAL recovery in the existing disposable CDC fixture, auditing the complete log. */
final class MarketDataCdcRecovery {
  private static final String PROBE_TOPIC = "cdc-recovery-probe";
  private static final byte[] KEY = "XTAI:2330".getBytes(StandardCharsets.UTF_8);
  private static final TopicPartition OUTPUT =
      new TopicPartition(TOPIC, Utils.toPositive(Utils.murmur2(KEY)) % PARTITIONS);
  private static final Pattern RESUME_POSITION =
      Pattern.compile("WAL resume position 'LSN\\{([0-9A-F]+/[0-9A-F]+)}' discovered");
  private static final Pattern SKIPPED_OFFSET =
      Pattern.compile("Snapshot ended with SnapshotResult \\[status=SKIPPED,.*lastCompletelyProcessedLsn=LSN\\{([0-9A-F]+/[0-9A-F]+)}");
  private final MarketDataCdcPublication fixture = new MarketDataCdcPublication();
  private final ObjectMapper mapper = new ObjectMapper();
  private final List<Input> committed = new ArrayList<>();
  private final List<TopicPartition> partitions =
      IntStream.range(0, PARTITIONS).mapToObj(id -> new TopicPartition(TOPIC, id)).toList();

  void verify() throws Exception {
    final CdcEnvironment environment = CdcEnvironment.marketDataRecovery();
    System.out.println("Market Data recovery run " + environment.runId);
    CdcRunEvidence evidence = null;
    final List<JsonNode> observations;
    try (environment) {
      environment.start();
      evidence = new CdcRunEvidence(environment);
      final String bootstrap = environment.bootstrap();
      final JdbcTemplate jdbc = new JdbcTemplate(environment.database);
      evidence.capture(fixture.awaitCapture(environment, jdbc));
      final JsonNode configuration = environment.connect.captureConfiguration(CONNECTOR);
      assertEquals("no_data", configuration.path("snapshot.mode").asText());
      assertEquals(SLOT, configuration.path("slot.name").asText());
      assertEquals(PUBLICATION, configuration.path("publication.name").asText());
      evidence.recoveryPhase("connector_configuration", configuration);
      final List<ConsumerRecord<byte[], byte[]>> source = prepareSource(bootstrap);
      final var service = fixture.service(environment);
      try (var consumer = fixture.consumer(bootstrap);
          var admin = admin(bootstrap)) {
        assertTopology(admin);
        assignOutput(consumer);
        assertTrue(consumer.endOffsets(partitions, Duration.ofSeconds(10)).values().stream()
            .allMatch(offset -> offset == 0));
        final var baselineFence = apply(jdbc, service, source.subList(0, 2));
        final var audit = new MarketDataCdcAudit(fixture.readIntents(jdbc, committed));
        observe(consumer, audit, false);
        final Checkpoint baseline = awaitCheckpoint(environment, jdbc, baselineFence, null);
        final Map<TopicPartition, Long> baselineBoundary = boundary(consumer, audit, false);
        final var baselineFacts = facts(baseline, baselineBoundary);
        baselineFacts.set("publications", mapper.valueToTree(audit.observations()));
        final var initialLogs = walLogs(environment);
        assertEquals(1, initialLogs.freshStarts());
        assertEquals(1, initialLogs.skippedSnapshots());
        assertEquals(0, initialLogs.executedSnapshots());
        assertTrue(initialLogs.resumePositions().isEmpty());
        baselineFacts.set("wal_logs", mapper.valueToTree(initialLogs));
        evidence.recoveryPhase("baseline", baselineFacts);

        final var worker = recoverWorker(environment, jdbc, evidence, service, source, consumer, audit, baseline);
        final var leader = recoverLeader(environment, jdbc, evidence, service, source, consumer, audit, worker, admin, bootstrap);
        final var kafka = recoverKafka(environment, jdbc, evidence, service, source, consumer, audit, leader, bootstrap);
        final var lastFence = apply(jdbc, service, source.subList(8, 9));
        audit.extend(fixture.readIntents(jdbc, committed));
        observe(consumer, audit, true);
        final var last = awaitCheckpoint(environment, jdbc, lastFence, kafka);
        final var finalBoundary = boundary(consumer, audit, true);
        final var finalLogs = walLogs(environment);
        assertEquals(initialLogs.freshStarts(), finalLogs.freshStarts(),
            "New initial WAL capture started during recovery");
        assertEquals(0, finalLogs.executedSnapshots(), "A snapshot executed during recovery");
        assertTrue(finalLogs.skippedSnapshots() > initialLogs.skippedSnapshots());
        assertTrue(!finalLogs.resumePositions().isEmpty());
        final var finalFacts = facts(last, finalBoundary);
        finalFacts.set("wal_logs", mapper.valueToTree(finalLogs));
        finalFacts.set("connector_configuration", environment.connect.captureConfiguration(CONNECTOR));
        assertEquals(configuration, finalFacts.path("connector_configuration"));
        assertEquals(9, committed.size());
        evidence.recoveryPhase("final", finalFacts);
        observations = rescan(bootstrap, jdbc, baselineBoundary, finalBoundary);
        assertEquals(audit.observations(), observations, "Independent rescan disagrees with live observation");
      }
    } catch (Exception | AssertionError failure) {
      if (evidence != null) {
        try {
          evidence.failed(environment, failure);
        } catch (Exception | AssertionError evidenceFailure) {
          failure.addSuppressed(evidenceFailure);
        }
      }
      throw failure;
    }
    evidence.complete(environment, observations);
  }

  private Checkpoint recoverWorker(
      CdcEnvironment environment, JdbcTemplate jdbc, CdcRunEvidence evidence,
      MarketDataProjectionApplicationService service, List<ConsumerRecord<byte[], byte[]>> source,
      KafkaConsumer<byte[], byte[]> consumer, MarketDataCdcAudit audit, Checkpoint before)
      throws Exception {
    final String originalAddress = taskAddress(environment.connect);
    final var original = environment.workerForTask(originalAddress);
    final var peer = environment.workers.stream().filter(worker -> !worker.equals(original)).findFirst().orElseThrow();
    final var originalProcess = environment.process(original);
    final var peerProcess = environment.process(peer);
    final String peerAddress = environment.workerAddress(peer);
    final var stopped = environment.killMarketDataWorker(original);
    final var inactive = awaitInactive(jdbc, before.slot());
    final var fence = apply(jdbc, service, source.subList(2, 4));
    assertTrue(!environment.process(original).running());
    final var written = slot(jdbc);
    assertTrue(!written.active(), "Peer resumed before outage intents were committed");
    requireRetained(before.slot(), written);
    audit.extend(fixture.readIntents(jdbc, committed));
    final var outage = mapper.createObjectNode();
    outage.put("task_worker_before", originalAddress).set("outage_wal_fence", mapper.valueToTree(fence));
    outage.set("original_process", mapper.valueToTree(originalProcess));
    outage.set("killed_process", mapper.valueToTree(stopped));
    outage.set("peer_process_before", mapper.valueToTree(peerProcess));
    outage.set("slot_inactive_before_write", mapper.valueToTree(inactive));
    outage.set("slot_inactive_after_write", mapper.valueToTree(written));
    outage.put("committed_intent_count", committed.size());
    evidence.recoveryPhase("worker_outage", outage);
    environment.connect = environment.endpoint(peer);
    final String replacementAddress = awaitTaskOnPeer(environment.connect, peerAddress);
    assertNotEquals(originalAddress, replacementAddress);
    assertEquals(peerAddress, replacementAddress);
    assertEquals(peerProcess, environment.process(peer));
    observe(consumer, audit, true);
    final var recovered = awaitCheckpoint(environment, jdbc, fence, before);
    assertNotEquals(before.slot().activePid(), recovered.slot().activePid());
    final var recoveredFacts = facts(recovered, boundary(consumer, audit, true));
    final var peerLogs = walLogs(List.of(peer));
    assertEquals(0, peerLogs.freshStarts(), "Peer restarted from a fresh capture");
    assertEquals(0, peerLogs.executedSnapshots());
    assertTrue(peerLogs.skippedOffsets().stream().mapToLong(this::lsn)
        .anyMatch(position -> position == before.processedLsn()));
    assertTrue(peerLogs.resumePositions().stream().mapToLong(this::lsn)
        .anyMatch(position -> position >= before.processedLsn()
            && position <= recovered.processedLsn()));
    recoveredFacts.set("peer_wal_logs", mapper.valueToTree(peerLogs));
    recoveredFacts.put("task_worker_after", replacementAddress);
    recoveredFacts.set("peer_process_after", mapper.valueToTree(environment.process(peer)));
    recoveredFacts.set("restarted_original_process",
        mapper.valueToTree(environment.restartMarketDataWorker(original)));
    evidence.recoveryPhase("worker_recovery", recoveredFacts);
    return recovered;
  }

  private Checkpoint recoverLeader(
      CdcEnvironment environment, JdbcTemplate jdbc, CdcRunEvidence evidence,
      MarketDataProjectionApplicationService service, List<ConsumerRecord<byte[], byte[]>> source,
      KafkaConsumer<byte[], byte[]> consumer, MarketDataCdcAudit audit, Checkpoint before,
      Admin admin, String bootstrap) throws Exception {
    final var initial = awaitLeader(admin, -1, 3);
    final var target = environment.brokerForLeader(initial.leader());
    final var original = environment.process(target);
    final var stopped = environment.stopLeader(target);
    final var elected = awaitLeader(admin, initial.leader().id(), 2);
    final var fence = apply(jdbc, service, source.subList(4, 6));
    assertTrue(!environment.process(target).running());
    audit.extend(fixture.readIntents(jdbc, committed));
    final var outage = mapper.createObjectNode();
    outage.set("outage_wal_fence", mapper.valueToTree(fence));
    outage.set("leader_before", partitionFact(initial));
    outage.set("leader_elected", partitionFact(elected));
    outage.set("original_process", mapper.valueToTree(original));
    outage.set("stopped_process", mapper.valueToTree(stopped));
    outage.put("committed_intent_count", committed.size());
    evidence.recoveryPhase("broker_leader_outage", outage);

    // Availability during a missing broker is a separate observation, not a recovery RTO gate.
    // Keep the old broker stopped while observing the actual new leader and its retained data.
    final var oldLeaderDown = mapper.createObjectNode();
    final var partialDeadline = Instant.now().plusSeconds(10);
    while (Instant.now().isBefore(partialDeadline) && !audit.complete()) {
      for (var record : consumer.poll(Duration.ofMillis(250))) {
        audit.accept(record, true);
      }
    }
    oldLeaderDown.put("all_intents_delivered", audit.complete());
    oldLeaderDown.put("physical_publications_observed", audit.observations().size());
    oldLeaderDown.set("leader_while_old_broker_stopped", partitionFact(awaitLeader(admin, initial.leader().id(), 2)));
    oldLeaderDown.set("independent_consumer", observeElectedLeader(bootstrap, jdbc, audit));
    try (var producer = probeProducer(bootstrap)) {
      oldLeaderDown.put("probe_producer_ack_offset", sendProbe(producer, "leader-elected"));
    }
    assertTrue(!environment.process(target).running());
    evidence.recoveryPhase("broker_leader_down_observation", oldLeaderDown);
    final var restarted = environment.restartLeader(target);
    observe(consumer, audit, true);
    final var recovered = awaitCheckpoint(environment, jdbc, fence, before);
    final var recoveredFacts = facts(recovered, boundary(consumer, audit, true));
    recoveredFacts.set("restarted_process", mapper.valueToTree(restarted));
    recoveredFacts.set("restored_isr", partitionFact(awaitLeader(admin, -1, 3)));
    evidence.recoveryPhase("broker_leader_recovery", recoveredFacts);
    return recovered;
  }

  private Checkpoint recoverKafka(
      CdcEnvironment environment, JdbcTemplate jdbc, CdcRunEvidence evidence,
      MarketDataProjectionApplicationService service, List<ConsumerRecord<byte[], byte[]>> source,
      KafkaConsumer<byte[], byte[]> consumer, MarketDataCdcAudit audit, Checkpoint before,
      String bootstrap) throws Exception {
    final var brokerProcesses = environment.brokers.stream().map(environment::process).toList();
    environment.stopBrokers();
    final var stopped = environment.brokers.stream().map(environment::process).toList();
    assertTrue(stopped.stream().noneMatch(CdcEnvironment.ProcessIdentity::running));
    final var fence = apply(jdbc, service, source.subList(6, 8));
    final var written = slot(jdbc);
    requireRetained(before.slot(), written);
    audit.extend(fixture.readIntents(jdbc, committed));
    final var outage = mapper.createObjectNode();
    outage.set("outage_wal_fence", mapper.valueToTree(fence));
    outage.set("broker_processes_before", mapper.valueToTree(brokerProcesses));
    outage.set("broker_processes_stopped", mapper.valueToTree(stopped));
    outage.set("slot_after_outage_writes", mapper.valueToTree(written));
    outage.put("committed_intent_count", committed.size());
    final var consumerFailure = assertThrows(TimeoutException.class,
        () -> consumer.endOffsets(partitions, Duration.ofSeconds(3)));
    outage.put("consumer_failure", consumerFailure.getClass().getName());
    try (var producer = probeProducer(bootstrap)) {
      final var producerFailure = assertThrows(TimeoutException.class,
          () -> sendProbe(producer, "unavailable"));
      outage.put("producer_failure", producerFailure.getClass().getName());
    }
    assertTrue(environment.brokers.stream().map(environment::process)
        .noneMatch(CdcEnvironment.ProcessIdentity::running));
    evidence.recoveryPhase("kafka_unavailable", outage);
    environment.startBrokers();
    observe(consumer, audit, true);
    final var recovered = awaitCheckpoint(environment, jdbc, fence, before);
    final var recoveredFacts = facts(recovered, boundary(consumer, audit, true));
    final var running = environment.brokers.stream().map(environment::process).toList();
    assertTrue(running.stream().allMatch(CdcEnvironment.ProcessIdentity::running));
    for (int index = 0; index < running.size(); index++) {
      assertEquals(brokerProcesses.get(index).containerId(), running.get(index).containerId());
      assertNotEquals(brokerProcesses.get(index).startedAt(), running.get(index).startedAt());
    }
    recoveredFacts.set("broker_processes_restarted", mapper.valueToTree(running));
    try (var producer = probeProducer(bootstrap);
        var observer = fixture.consumer(bootstrap)) {
      final long offset = sendProbe(producer, "recovered");
      final var probe = new TopicPartition(PROBE_TOPIC, 0);
      observer.assign(List.of(probe));
      observer.seekToBeginning(List.of(probe));
      final var deadline = Instant.now().plusSeconds(20);
      boolean seen = false;
      boolean leaderProbeSeen = false;
      while (Instant.now().isBefore(deadline) && !seen) {
        for (var record : observer.poll(Duration.ofMillis(250))) {
          if (record.offset() == 0) {
            assertArrayEquals("leader-elected".getBytes(StandardCharsets.UTF_8), record.value());
            leaderProbeSeen = true;
          } else {
            assertEquals(offset, record.offset());
            assertArrayEquals("recovered".getBytes(StandardCharsets.UTF_8), record.value());
            seen = true;
          }
        }
      }
      assertEquals(1L, offset, "Unavailable producer unexpectedly appended a record");
      assertTrue(leaderProbeSeen);
      assertTrue(seen, "Independent consumer did not receive post-recovery producer ACK");
      recoveredFacts.put("producer_ack_offset", offset).put("consumer_probe_observed", true);
    }
    evidence.recoveryPhase("kafka_recovery", recoveredFacts);
    return recovered;
  }

  private JsonNode observeElectedLeader(String bootstrap, JdbcTemplate jdbc,
      MarketDataCdcAudit originalAudit) throws Exception {
    final var independent = new MarketDataCdcAudit(fixture.readIntents(jdbc, committed));
    try (var consumer = fixture.consumer(bootstrap)) {
      consumer.assign(List.of(OUTPUT));
      consumer.seekToBeginning(List.of(OUTPUT));
      final var end = consumer.endOffsets(List.of(OUTPUT), Duration.ofSeconds(10));
      final var deadline = Instant.now().plusSeconds(15);
      while (!atBoundary(consumer, end) && Instant.now().isBefore(deadline)) {
        for (var record : consumer.poll(Duration.ofMillis(250))) {
          if (record.offset() < end.get(OUTPUT)) {
            independent.accept(record, true);
          }
        }
      }
      independent.requireBoundary(end);
      assertTrue(independent.observations().size() >= originalAudit.observations().size());
      return mapper.createObjectNode().put("partition", OUTPUT.partition())
          .put("end_offset", end.get(OUTPUT))
          .put("exact_records_observed", independent.observations().size());
    }
  }

  private List<ConsumerRecord<byte[], byte[]>> prepareSource(String bootstrap) throws Exception {
    final var inputs = new ArrayList<Input>();
    for (int i = 0; i < 9; i++) {
      inputs.add(fixture.input(0, i, "2330", i + 1));
    }
    fixture.produceInputs(bootstrap, inputs);
    final var records = new ArrayList<ConsumerRecord<byte[], byte[]>>();
    try (var observer = fixture.consumer(bootstrap)) {
      final var source = new TopicPartition(SOURCE_TOPIC, 0);
      observer.assign(List.of(source));
      observer.seekToBeginning(List.of(source));
      final var deadline = Instant.now().plusSeconds(30);
      while (Instant.now().isBefore(deadline) && records.size() < inputs.size()) {
        for (var record : observer.poll(Duration.ofMillis(250))) {
          final Input expected = inputs.get(records.size());
          assertEquals(expected.offset(), record.offset());
          assertArrayEquals(expected.envelope().rawValue(), record.value());
          FinalMatchingEventTransportValidator.requireKafkaRecord(
              record.key(), record.partition(), expected.envelope());
          records.add(record);
        }
      }
      assertEquals(inputs.size(), records.size());
    }
    return List.copyOf(records);
  }

  /** Commits only previously received, independently verified Matching source records. */
  private WriteFence apply(JdbcTemplate jdbc, MarketDataProjectionApplicationService service,
      List<ConsumerRecord<byte[], byte[]>> records) throws Exception {
    final long firstLsn = walPosition(jdbc);
    long lastLsn = firstLsn;
    long lastTx = -1;
    for (var record : records) {
      lastLsn = walPosition(jdbc);
      final var envelope = FinalMatchingEventEnvelope.parse(record.value());
      FinalMatchingEventTransportValidator.requireKafkaRecord(record.key(), record.partition(), envelope);
      final var result = service.project(envelope, record.partition(), record.offset());
      assertTrue(result.applied());
      final long sequence = committed.size() + 1L;
      assertEquals(sequence, result.snapshot().orElseThrow().instrumentSequence());
      committed.add(new Input(record.partition(), record.offset(), "2330", sequence, envelope));
      lastTx = jdbc.queryForObject("SELECT xmin::text::bigint FROM " + OUTBOX
          + " WHERE source_matching_event_id = ?", Long.class, envelope.eventIdBytes());
    }
    assertTrue(lastTx > 0);
    return new WriteFence(firstLsn, lastLsn, lastTx);
  }

  private void assignOutput(KafkaConsumer<byte[], byte[]> consumer) {
    assertEquals(PARTITIONS, consumer.partitionsFor(TOPIC, Duration.ofSeconds(10)).size());
    consumer.assign(partitions);
    consumer.seekToBeginning(partitions);
  }

  private void observe(KafkaConsumer<byte[], byte[]> consumer, MarketDataCdcAudit audit,
      boolean recovering) throws Exception {
    final var deadline = Instant.now().plusSeconds(90);
    while (!audit.complete() && Instant.now().isBefore(deadline)) {
      for (var record : consumer.poll(Duration.ofMillis(250))) {
        audit.accept(record, recovering);
      }
    }
    audit.requireComplete();
  }

  private Map<TopicPartition, Long> boundary(KafkaConsumer<byte[], byte[]> consumer,
      MarketDataCdcAudit audit, boolean recovering) throws Exception {
    // Drain any physical duplicates already present at the captured end offsets.
    final var ends = consumer.endOffsets(partitions, Duration.ofSeconds(10));
    final var deadline = Instant.now().plusSeconds(30);
    while (!atBoundary(consumer, ends) && Instant.now().isBefore(deadline)) {
      for (var record : consumer.poll(Duration.ofMillis(250))) {
        audit.accept(record, recovering);
      }
    }
    audit.requireBoundary(ends);
    return ends;
  }

  private boolean atBoundary(KafkaConsumer<byte[], byte[]> consumer, Map<TopicPartition, Long> ends) {
    return ends.entrySet().stream()
        .allMatch(entry -> consumer.position(entry.getKey(), Duration.ofSeconds(5)) >= entry.getValue());
  }

  private List<JsonNode> rescan(String bootstrap, JdbcTemplate jdbc,
      Map<TopicPartition, Long> baseline, Map<TopicPartition, Long> end) throws Exception {
    final var audit = new MarketDataCdcAudit(fixture.readIntents(jdbc, committed));
    try (var consumer = fixture.consumer(bootstrap)) {
      assignOutput(consumer);
      final var deadline = Instant.now().plusSeconds(45);
      while (!atBoundary(consumer, end) && Instant.now().isBefore(deadline)) {
        for (var record : consumer.poll(Duration.ofMillis(250))) {
          final var partition = new TopicPartition(record.topic(), record.partition());
          if (record.offset() < end.get(partition)) {
            audit.accept(record, record.offset() >= baseline.get(partition));
          }
        }
      }
      audit.requireBoundary(end);
      audit.requireComplete();
    }
    return audit.observations();
  }

  private String awaitTaskOnPeer(CdcConnect peer, String expected) throws Exception {
    final var deadline = Instant.now().plusSeconds(90);
    while (Instant.now().isBefore(deadline)) {
      final var status = peer.status(CONNECTOR);
      if ("RUNNING".equals(status.path("connector").path("state").asText())
          && status.path("tasks").size() == 1) {
        final var task = status.path("tasks").get(0);
        if ("RUNNING".equals(task.path("state").asText())
            && expected.equals(task.path("worker_id").asText())) {
          return expected;
        }
      }
      Thread.sleep(250);
    }
    throw new IllegalStateException("Task did not reassign to the existing peer");
  }

  private String taskAddress(CdcConnect connect) throws Exception {
    final var status = connect.status(CONNECTOR);
    assertEquals("RUNNING", status.path("connector").path("state").asText());
    assertEquals(1, status.path("tasks").size());
    final var task = status.path("tasks").get(0);
    assertEquals("RUNNING", task.path("state").asText());
    final String address = task.path("worker_id").asText();
    assertTrue(!address.isBlank());
    return address;
  }

  private long walPosition(JdbcTemplate jdbc) {
    return lsn(jdbc.queryForObject("SELECT pg_current_wal_insert_lsn()::text", String.class));
  }

  private Slot slot(JdbcTemplate jdbc) {
    final var rows = jdbc.query(
        """
        SELECT s.slot_name, s.plugin, s.database, s.active, coalesce(s.active_pid, 0),
          s.restart_lsn::text, s.confirmed_flush_lsn::text, s.wal_status,
          s.invalidation_reason, coalesce(r.state, '')
        FROM pg_replication_slots s LEFT JOIN pg_stat_replication r ON s.active_pid = r.pid
        WHERE s.slot_name = ? AND s.database = current_database()
        """,
        (row, ignored) -> new Slot(row.getString(1), row.getString(2), row.getString(3),
            row.getBoolean(4), row.getLong(5), row.getString(6), row.getString(7),
            row.getString(8), row.getString(9), row.getString(10)), SLOT);
    assertEquals(1, rows.size(), "Original slot absent");
    final Slot current = rows.getFirst();
    assertEquals("pgoutput", current.plugin());
    assertTrue(List.of("reserved", "extended").contains(current.walStatus()), current.toString());
    org.junit.jupiter.api.Assertions.assertNull(current.invalidationReason());
    assertTrue(lsn(current.restartLsn()) <= lsn(current.confirmedLsn()));
    assertEquals(List.of(OUTBOX), jdbc.queryForList(
        "SELECT schemaname || '.' || tablename FROM pg_publication_tables WHERE pubname = ?",
        String.class, PUBLICATION));
    return current;
  }

  private Slot awaitInactive(JdbcTemplate jdbc, Slot previous) throws InterruptedException {
    final var deadline = Instant.now().plusSeconds(5);
    while (Instant.now().isBefore(deadline)) {
      final var current = slot(jdbc);
      requireRetained(previous, current);
      if (!current.active()) {
        return current;
      }
      Thread.sleep(50);
    }
    throw new IllegalStateException("Original replication connection did not become inactive");
  }

  private Checkpoint awaitCheckpoint(CdcEnvironment environment, JdbcTemplate jdbc,
      WriteFence fence, Checkpoint previous) throws Exception {
    final var deadline = Instant.now().plusSeconds(90);
    JsonNode latest = null;
    Slot current = null;
    while (Instant.now().isBefore(deadline)) {
      current = slot(jdbc);
      if (previous != null) {
        requireRetained(previous.slot(), current);
      }
      try {
        latest = environment.connect.offsets(CONNECTOR);
      } catch (java.io.IOException unavailable) {
        Thread.sleep(250);
        continue;
      }
      if (latest.isArray() && latest.size() == 1) {
        final var sourceOffset = latest.get(0).path("offset");
        final long commit = sourceOffset.path("lsn_commit").asLong(-1);
        final long processed = sourceOffset.path("lsn_proc").asLong(-1);
        if (processed > fence.lastLsn() && sourceOffset.path("txId").asLong(-1) == fence.lastTx()
            && commit > 0 && lsn(current.confirmedLsn()) >= commit
            && current.active() && "streaming".equals(current.state())) {
          assertTrue(!sourceOffset.path("snapshot").asBoolean(false));
          if (previous != null) {
            assertEquals(previous.offset().get(0).path("partition"), latest.get(0).path("partition"));
            assertTrue(commit > previous.commitLsn(), "Durable Connect commit checkpoint did not advance");
            assertTrue(processed > previous.processedLsn(), "Durable Connect processed LSN did not advance");
          }
          return new Checkpoint(latest, current, commit, processed, fence);
        }
      }
      Thread.sleep(250);
    }
    throw new IllegalStateException("No durable WAL checkpoint covering committed batch: fence="
        + fence + ", offset=" + latest + ", slot=" + current);
  }

  private void requireRetained(Slot before, Slot after) {
    assertEquals(before.name(), after.name());
    assertEquals(before.plugin(), after.plugin());
    assertEquals(before.database(), after.database());
    assertTrue(lsn(after.restartLsn()) >= lsn(before.restartLsn()));
    assertTrue(lsn(after.confirmedLsn()) >= lsn(before.confirmedLsn()));
  }

  private long lsn(String text) {
    assertNotNull(text, "Missing WAL LSN");
    final String[] parts = text.split("/", -1);
    assertEquals(2, parts.length);
    return (Long.parseLong(parts[0], 16) << 32) | Long.parseLong(parts[1], 16);
  }

  private ObjectNode facts(Checkpoint checkpoint, Map<TopicPartition, Long> ends) {
    final var result = mapper.createObjectNode();
    result.set("checkpoint", mapper.valueToTree(checkpoint));
    final var offsets = result.putObject("kafka_end_offsets");
    ends.forEach((partition, offset) -> offsets.put(Integer.toString(partition.partition()), offset));
    result.put("committed_intent_count", committed.size());
    return result;
  }

  private WalLogs walLogs(CdcEnvironment environment) {
    return walLogs(environment.workers);
  }

  /** Retains only known state markers and LSNs, never connector configuration or raw logs. */
  private WalLogs walLogs(List<GenericContainer<?>> workers) {
    int freshStarts = 0;
    int skippedSnapshots = 0;
    int executedSnapshots = 0;
    final List<String> resumePositions = new ArrayList<>();
    final List<String> skippedOffsets = new ArrayList<>();
    for (var worker : workers) {
      for (String line : worker.getLogs().lines().toList()) {
        if (line.contains("No previous LSN found in Kafka")) {
          freshStarts++;
        }
        if (line.contains("Snapshot ended with SnapshotResult [status=SKIPPED")) {
          skippedSnapshots++;
          final var offset = SKIPPED_OFFSET.matcher(line);
          if (offset.find()) {
            skippedOffsets.add(offset.group(1));
          }
        } else if (line.contains("Snapshot ended with SnapshotResult [status=")) {
          executedSnapshots++;
        }
        final var resume = RESUME_POSITION.matcher(line);
        if (resume.find()) {
          resumePositions.add(resume.group(1));
        }
      }
    }
    return new WalLogs(freshStarts, skippedSnapshots, executedSnapshots,
        List.copyOf(resumePositions), List.copyOf(skippedOffsets));
  }

  private Admin admin(String bootstrap) {
    return Admin.create(Map.of("bootstrap.servers", bootstrap,
        "default.api.timeout.ms", "5000", "request.timeout.ms", "5000"));
  }

  private void assertTopology(Admin admin) throws Exception {
    final var description = admin.describeTopics(List.of(TOPIC)).allTopicNames()
        .get(10, TimeUnit.SECONDS).get(TOPIC);
    assertEquals(PARTITIONS, description.partitions().size());
    for (var partition : description.partitions()) {
      assertEquals(3, partition.replicas().size());
      assertEquals(3L, partition.replicas().stream().map(node -> node.id()).distinct().count());
    }
    final var resource = new ConfigResource(ConfigResource.Type.TOPIC, TOPIC);
    final var configuration = admin.describeConfigs(List.of(resource)).all()
        .get(10, TimeUnit.SECONDS).get(resource);
    assertEquals("2", configuration.get("min.insync.replicas").value());
    assertEquals("false", configuration.get("unclean.leader.election.enable").value());
  }

  private TopicPartitionInfo awaitLeader(Admin admin, int excludedLeader, int isr) throws Exception {
    final var deadline = Instant.now().plusSeconds(90);
    while (Instant.now().isBefore(deadline)) {
      try {
        final var observed = admin.describeTopics(List.of(TOPIC)).allTopicNames()
            .get(10, TimeUnit.SECONDS).get(TOPIC).partitions().stream()
            .filter(partition -> partition.partition() == OUTPUT.partition()).findFirst().orElseThrow();
        if (observed.leader() != null && observed.leader().id() >= 0
            && observed.leader().id() != excludedLeader && observed.isr().size() == isr
            && observed.replicas().size() == 3) {
          return observed;
        }
      } catch (ExecutionException | java.util.concurrent.TimeoutException unavailable) {
        // Election and broker recovery can make the metadata temporarily unavailable.
      }
      Thread.sleep(250);
    }
    throw new IllegalStateException("Output partition did not establish expected leader and ISR");
  }

  private JsonNode partitionFact(TopicPartitionInfo partition) {
    final var fact = mapper.createObjectNode().put("partition", partition.partition())
        .put("leader", partition.leader().id());
    fact.set("replicas", mapper.valueToTree(partition.replicas().stream().map(node -> node.id()).toList()));
    fact.set("isr", mapper.valueToTree(partition.isr().stream().map(node -> node.id()).toList()));
    return fact;
  }

  private KafkaProducer<byte[], byte[]> probeProducer(String bootstrap) {
    return new KafkaProducer<>(Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
        ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName(),
        ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName(),
        ProducerConfig.ACKS_CONFIG, "all", ProducerConfig.MAX_BLOCK_MS_CONFIG, "3000",
        ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "2000", ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "5000"));
  }

  private long sendProbe(KafkaProducer<byte[], byte[]> producer, String value) throws Exception {
    try {
      return producer.send(new ProducerRecord<>(PROBE_TOPIC, 0, KEY,
          value.getBytes(StandardCharsets.UTF_8))).get(8, TimeUnit.SECONDS).offset();
    } catch (ExecutionException failure) {
      if (failure.getCause() instanceof TimeoutException timeout) {
        throw timeout;
      }
      throw failure;
    }
  }

  private record Slot(String name, String plugin, String database, boolean active, long activePid,
      String restartLsn, String confirmedLsn, String walStatus, String invalidationReason, String state) {}

  private record WriteFence(long firstLsn, long lastLsn, long lastTx) {}

  private record Checkpoint(JsonNode offset, Slot slot, long commitLsn, long processedLsn,
      WriteFence writeFence) {}

  private record WalLogs(int freshStarts, int skippedSnapshots, int executedSnapshots,
      List<String> resumePositions, List<String> skippedOffsets) {}
}
