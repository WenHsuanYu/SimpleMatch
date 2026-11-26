package com.simplematch.tools.dependencies;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.ByteString;
import com.simplematch.contracts.common.v2.Side;
import com.simplematch.contracts.common.v2.VenueInstrument;
import com.simplematch.contracts.marketdata.runtime.v1.MarketDataSnapshot;
import com.simplematch.contracts.matching.runtime.v1.ArtifactIdentity;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventTransportValidator;
import com.simplematch.contracts.matching.runtime.v1.MatchingEvent;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventIdentityV1;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventType;
import com.simplematch.contracts.matching.runtime.v1.OrderRested;
import com.simplematch.marketdataprojection.runtime.MarketDataProjectionApplicationService;
import com.simplematch.marketdataprojection.store.JdbcMarketDataProjectionStore;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.utils.Utils;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;

/** Verifies the actual projection transaction and normal CDC publication in a fresh environment. */
final class MarketDataCdcPublication {
  private static final String TOPIC = "marketdata.events";
  private static final String SOURCE_TOPIC = "matching.events";
  private static final String CONNECTOR = "market-data-projection-outbox";
  private static final String SLOT = "market_data_projection_outbox";
  private static final String PUBLICATION = "dbz_market_data_projection_outbox";
  private static final String OUTBOX = "market_data_projection.market_data_events_outbox";
  private static final int PARTITIONS = 15;
  private static final String SESSION = "2026-08-11-regular";
  private static final Instant GENERATED_AT = Instant.parse("2026-08-11T01:02:03Z");
  private final ObjectMapper mapper = new ObjectMapper();

  void verify() throws Exception {
    final CdcEnvironment environment = CdcEnvironment.marketData();
    final List<JsonNode> observations;
    final CdcRunEvidence evidence;
    try (environment) {
      environment.start();
      evidence = new CdcRunEvidence(environment);
      final JdbcTemplate jdbc = new JdbcTemplate(environment.database);
      try (var consumer = consumer(environment.bootstrap())) {
        final var partitions =
            IntStream.range(0, PARTITIONS)
                .mapToObj(partition -> new TopicPartition(TOPIC, partition))
                .toList();
        assertEquals(PARTITIONS, consumer.partitionsFor(TOPIC, Duration.ofSeconds(10)).size());
        consumer.assign(partitions);
        assertTrue(
            consumer.endOffsets(partitions, Duration.ofSeconds(10)).values().stream()
                .allMatch(offset -> offset == 0L),
            "Fresh target topic already contains records");
        consumer.seekToBeginning(partitions);
        evidence.capture(awaitCapture(environment, jdbc));

        final Map<String, Intent> intents =
            readIntents(jdbc, projectAssigned(environment, evidence));
        observations = observe(consumer, intents);
      }
    }
    evidence.complete(environment, observations);
  }

  private JsonNode awaitCapture(CdcEnvironment environment, JdbcTemplate jdbc) throws Exception {
    assertEquals(2, environment.workers.size());
    final var deadline = Instant.now().plusSeconds(90);
    List<Map<String, Object>> slots = List.of();
    while (Instant.now().isBefore(deadline)) {
      slots =
          jdbc.queryForList(
              """
              SELECT s.slot_name, s.restart_lsn::text, s.confirmed_flush_lsn::text, r.state
              FROM pg_replication_slots s JOIN pg_stat_replication r ON s.active_pid = r.pid
              WHERE s.slot_name = ? AND s.active AND s.plugin = 'pgoutput'
                AND s.database = current_database() AND s.restart_lsn IS NOT NULL
                AND s.confirmed_flush_lsn IS NOT NULL AND r.state = 'streaming'
              """,
              SLOT);
      if (slots.size() == 1) {
        break;
      }
      Thread.sleep(250);
    }
    assertEquals(1, slots.size(), "Fresh logical capture did not reach streaming");
    assertEquals(
        List.of(OUTBOX),
        jdbc.queryForList(
            "SELECT schemaname || '.' || tablename FROM pg_publication_tables WHERE pubname = ?",
            String.class,
            PUBLICATION));
    assertEquals(0L, jdbc.queryForObject("SELECT count(*) FROM " + OUTBOX, Long.class));
    final var status = environment.connect.status(CONNECTOR);
    assertEquals("RUNNING", status.path("connector").path("state").asText());
    assertEquals(1, status.path("tasks").size());
    assertEquals("RUNNING", status.path("tasks").get(0).path("state").asText());
    final var capture =
        mapper.createObjectNode()
            .put("observed_at", Instant.now().toString())
            .put("outbox_rows_before_first_intent", 0)
            .put("publication", PUBLICATION)
            .put("table", OUTBOX);
    capture.set("slot", mapper.valueToTree(slots.getFirst()));
    capture.set("connector_status", status);
    final var workers = capture.putArray("workers");
    for (var worker : environment.workers) {
      final var endpoint = new CdcConnect("http://" + worker.getHost() + ":" + worker.getMappedPort(8083));
      assertEquals(status, endpoint.status(CONNECTOR));
      final var configuration =
          worker.execInContainer(
              "grep", "-E",
              "^(group.id|config.storage.topic|offset.storage.topic|status.storage.topic|producer.acks|producer.enable.idempotence|producer.max.in.flight.requests.per.connection)=",
              "/kafka/config/connect-distributed.properties");
      assertEquals(0, configuration.getExitCode());
      final var settings = configuration.getStdout().lines().collect(java.util.stream.Collectors.toSet());
      assertTrue(settings.containsAll(List.of(
          "group.id=simplematch-market-data-connect-local",
          "config.storage.topic=simplematch-market-data-connect-configs",
          "offset.storage.topic=simplematch-market-data-connect-offsets",
          "status.storage.topic=simplematch-market-data-connect-status",
          "producer.acks=all",
          "producer.enable.idempotence=true",
          "producer.max.in.flight.requests.per.connection=1")), settings::toString);
      workers.addObject().put("container_id", worker.getContainerId()).put("configuration", configuration.getStdout());
    }
    return capture;
  }

  private List<Input> projectAssigned(CdcEnvironment environment, CdcRunEvidence evidence)
      throws Exception {
    final var assignments = new ConcurrentHashMap<Integer, Assignment>();
    final var plan = new AtomicReference<Map<Integer, List<Input>>>();
    final var completed = new CountDownLatch(2);
    try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
      final var firstReplica = executor.submit(
          () -> project(environment, new Replica(0, assignments, plan, completed)));
      final var secondReplica = executor.submit(
          () -> project(environment, new Replica(1, assignments, plan, completed)));
      final var deadline = Instant.now().plusSeconds(45);
      Assignment first = null;
      Assignment second = null;
      while (Instant.now().isBefore(deadline)) {
        first = assignments.get(0);
        second = assignments.get(1);
        if (completeAssignment(first, second)) {
          break;
        }
        Thread.sleep(250);
      }
      assertTrue(completeAssignment(first, second), "Both Kafka group members need disjoint assignments");
      final int firstPartition = first.partitions().stream().mapToInt(Integer::intValue).min().orElseThrow();
      final int secondPartition = second.partitions().stream().mapToInt(Integer::intValue).min().orElseThrow();
      final List<Input> firstInputs = List.of(input(firstPartition, 0, "2330", 1),
          input(firstPartition, 1, "2330", 2), input(firstPartition, 2, "2330", 3));
      final List<Input> secondInputs = List.of(input(secondPartition, 0, "2331", 1),
          input(secondPartition, 1, "2331", 2));
      final List<Input> all = new ArrayList<>(firstInputs);
      all.addAll(secondInputs);
      plan.set(Map.of(0, firstInputs, 1, secondInputs));
      evidence.projectionAssignments(mapper.valueToTree(List.of(first, second)));
      produceInputs(environment.bootstrap(), all);
      firstReplica.get(60, TimeUnit.SECONDS);
      secondReplica.get(60, TimeUnit.SECONDS);
      return all;
    }
  }

  private boolean completeAssignment(Assignment first, Assignment second) {
    if (first == null || second == null || first.generation() != second.generation()
        || first.generation() <= 0 || first.partitions().isEmpty() || second.partitions().isEmpty()) {
      return false;
    }
    final var union = new HashSet<>(first.partitions());
    return union.addAll(second.partitions())
        && union.size() == PARTITIONS
        && first.partitions().size() + second.partitions().size() == PARTITIONS;
  }

  private void produceInputs(String bootstrap, List<Input> inputs) throws Exception {
    try (var producer = new KafkaProducer<byte[], byte[]>(Map.of(
        ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
        ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName(),
        ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName(),
        ProducerConfig.ACKS_CONFIG, "all",
        ProducerConfig.MAX_BLOCK_MS_CONFIG, "10000",
        ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "15000",
        ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "10000"))) {
      for (Input input : inputs) {
        final var metadata = producer.send(new ProducerRecord<>(SOURCE_TOPIC, input.partition(),
            input.envelope().eventIdBytes(), input.envelope().rawValue())).get(10, TimeUnit.SECONDS);
        assertEquals(input.partition(), metadata.partition());
        assertEquals(input.offset(), metadata.offset());
      }
    }
  }

  private Void project(CdcEnvironment environment, Replica replica) throws Exception {
    // Each Kafka group member owns its own projection store and transaction manager.
    final var source =
        new DriverManagerDataSource(environment.postgres.getJdbcUrl(),
            environment.postgres.getUsername(), environment.postgres.getPassword());
    final var service =
        new MarketDataProjectionApplicationService(
            new JdbcMarketDataProjectionStore(new JdbcTemplate(source)),
            new TransactionTemplate(new DataSourceTransactionManager(source)),
            Clock.fixed(GENERATED_AT, ZoneOffset.UTC));
    try (var consumer = sourceConsumer(environment.bootstrap())) {
      consumer.subscribe(List.of(SOURCE_TOPIC));
      final var deadline = Instant.now().plusSeconds(85);
      int processed = 0;
      boolean finished = false;
      while (Instant.now().isBefore(deadline)) {
        final var records = consumer.poll(Duration.ofMillis(250));
        final var metadata = consumer.groupMetadata();
        final var assigned = consumer.assignment().stream().map(TopicPartition::partition)
            .collect(java.util.stream.Collectors.toUnmodifiableSet());
        replica.assignments().put(replica.index(),
            new Assignment(metadata.memberId(), metadata.generationId(), assigned));
        final var current = replica.plan().get();
        if (current == null) {
          assertTrue(records.isEmpty(), "Input arrived before both replicas were assigned");
          continue;
        }
        final var expected = current.get(replica.index());
        assertTrue(assigned.contains(expected.getFirst().partition()), "Assigned source partition moved");
        for (var record : records) {
          assertTrue(processed < expected.size(), "Unexpected input record");
          final Input input = expected.get(processed++);
          assertEquals(input.partition(), record.partition());
          assertEquals(input.offset(), record.offset());
          assertArrayEquals(input.envelope().rawValue(), record.value());
          final var envelope = FinalMatchingEventEnvelope.parse(record.value());
          FinalMatchingEventTransportValidator.requireKafkaRecord(record.key(), record.partition(), envelope);
          final var result = service.project(envelope, record.partition(), record.offset());
          assertTrue(result.applied());
          assertEquals(input.sequence(), result.snapshot().orElseThrow().instrumentSequence());
        }
        if (!finished && processed == expected.size()) {
          finished = true;
          replica.completed().countDown();
        }
        if (replica.completed().getCount() == 0) {
          return null;
        }
      }
      throw new IllegalStateException("Both replicas did not process their assigned inputs");
    }
  }

  private Map<String, Intent> readIntents(JdbcTemplate jdbc, List<Input> inputs) throws Exception {
    final var rows =
        jdbc.query(
            "SELECT event_id, source_matching_event_id, source_payload_sha256, message_key, topic,"
                + " payload, created_at_unix_ms FROM " + OUTBOX,
            (row, ignored) ->
                new Intent(
                    ByteString.copyFrom(row.getBytes(1)),
                    ByteString.copyFrom(row.getBytes(2)),
                    ByteString.copyFrom(row.getBytes(3)),
                    row.getString(4),
                    row.getString(5),
                    ByteString.copyFrom(row.getBytes(6)),
                    row.getLong(7)));
    assertEquals(inputs.size(), rows.size());
    final var bySource = new HashMap<String, Intent>();
    for (Intent row : rows) {
      assertNull(bySource.put(hex(row.sourceId().toByteArray()), row));
    }
    final var byEvent = new HashMap<String, Intent>();
    for (Input input : inputs) {
      final String sourceId = hex(input.envelope().eventIdBytes());
      final Intent row = bySource.get(sourceId);
      assertNotNull(row, "Missing committed source " + sourceId);
      assertEquals(ByteString.copyFrom(input.envelope().payloadSha256()), row.sourceHash());
      assertEquals("XTAI:" + input.symbol(), row.key());
      assertEquals(TOPIC, row.topic());
      assertEquals(GENERATED_AT.toEpochMilli(), row.timestamp());
      final var snapshot = MarketDataSnapshot.parseFrom(row.payload());
      assertEquals(sourceId, snapshot.getSourceMatchingEventId());
      assertEquals(hex(row.eventId().toByteArray()), snapshot.getEventId());
      assertEquals(input.sequence(), snapshot.getInstrumentSequence());
      assertEquals(input.partition(), snapshot.getSourcePartitionId());
      assertEquals(input.offset(), snapshot.getSourceKafkaOffset());
      assertEquals(input.symbol(), snapshot.getSymbol());
      assertEquals("XTAI", snapshot.getVenueMic());
      assertEquals(SESSION, snapshot.getTradingSessionId());
      assertEquals(GENERATED_AT.toEpochMilli(), snapshot.getGeneratedAtUnixMs());
      assertTrue(snapshot.getIsSnapshot());
      assertNull(byEvent.put(snapshot.getEventId(), row));
    }
    return byEvent;
  }

  private List<JsonNode> observe(KafkaConsumer<byte[], byte[]> consumer, Map<String, Intent> intents)
      throws Exception {
    final var seen = new HashSet<String>();
    final var sequences = new HashMap<String, Long>();
    final List<JsonNode> observations = new ArrayList<>();
    final Instant deadline = Instant.now().plusSeconds(90);
    Instant completeAt = null;
    while (Instant.now().isBefore(deadline)) {
      for (var record : consumer.poll(Duration.ofMillis(250))) {
        final var snapshot = MarketDataSnapshot.parseFrom(record.value());
        final Intent intent = intents.get(snapshot.getEventId());
        assertNotNull(intent, "Unexpected logical event " + snapshot.getEventId());
        verifyRecord(record, intent);
        final boolean first = seen.add(snapshot.getEventId());
        if (first) {
          final long expected = sequences.getOrDefault(intent.key(), 0L) + 1;
          assertEquals(expected, snapshot.getInstrumentSequence(), intent.key());
          sequences.put(intent.key(), expected);
        }
        observations.add(
            mapper.createObjectNode()
                .put("event_id", snapshot.getEventId())
                .put("source_matching_event_id", snapshot.getSourceMatchingEventId())
                .put("key", intent.key())
                .put("partition", record.partition())
                .put("offset", record.offset())
                .put("source_partition", snapshot.getSourcePartitionId())
                .put("source_offset", snapshot.getSourceKafkaOffset())
                .put("sequence", snapshot.getInstrumentSequence())
                .put("generated_at_unix_ms", snapshot.getGeneratedAtUnixMs())
                .put("payload_hex", hex(record.value()))
                .put("id_header_hex", hex(record.headers().lastHeader("id").value()))
                .put("first_delivery", first));
      }
      if (seen.size() == intents.size()) {
        if (completeAt == null) {
          completeAt = Instant.now();
        } else if (Instant.now().isAfter(completeAt.plusSeconds(2))) {
          break;
        }
      }
    }
    assertEquals(intents.keySet(), seen, "Not every committed intent reached Kafka");
    return observations;
  }

  private void verifyRecord(ConsumerRecord<byte[], byte[]> record, Intent intent) {
    final byte[] key = intent.key().getBytes(StandardCharsets.UTF_8);
    assertEquals(intent.topic(), record.topic());
    assertArrayEquals(key, record.key());
    assertEquals(Utils.toPositive(Utils.murmur2(key)) % PARTITIONS, record.partition());
    assertEquals(intent.payload(), ByteString.copyFrom(record.value()));
    final var idHeader = record.headers().lastHeader("id");
    assertNotNull(idHeader, "Event Router omitted its event identity header");
    assertArrayEquals(
        Base64.getEncoder().encode(intent.eventId().toByteArray()), idHeader.value());
  }

  private KafkaConsumer<byte[], byte[]> consumer(String bootstrap) {
    return new KafkaConsumer<>(Map.of(
        ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
        ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName(),
        ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName(),
        ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false",
        ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none",
        ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed",
        ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "10000"));
  }

  private KafkaConsumer<byte[], byte[]> sourceConsumer(String bootstrap) {
    return new KafkaConsumer<>(Map.of(
        ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
        ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName(),
        ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName(),
        ConsumerConfig.GROUP_ID_CONFIG, "market-data-projection",
        ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false",
        ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
        ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "10000"));
  }

  private Input input(int partition, long offset, String symbol, int sequence) throws Exception {
    final long identity = partition * 1000L + offset;
    final String command = uuid(100 + identity);
    final var event =
        MatchingEvent.newBuilder()
            .setSchemaVersion(1)
            .setIdentityVersion(1)
            .setEventId(ByteString.copyFrom(MatchingEventIdentityV1.eventId(
                SESSION, partition, UUID.fromString(command), 0)))
            .setTradingSessionId(SESSION)
            .setPartitionId(partition)
            .setSourceCommandId(command)
            .setSourceInputOffset(offset)
            .setOutputIndex(0)
            .setArtifactIdentity(ArtifactIdentity.newBuilder()
                .setTradingDay("2026-08-11")
                .setContentSha256("7cd06c51691bcde248e606ed1adfaddc4bd10ece582a6803fd2f04155a032943"))
            .setRoutingAlgorithmVersion("stable-least-loaded-v1")
            .setEventType(MatchingEventType.MATCHING_EVENT_TYPE_ORDER_RESTED)
            .setOrderRested(OrderRested.newBuilder()
                .setOrderId(uuid(200 + identity))
                .setAccountId(uuid(300))
                .setInstrument(VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol(symbol))
                .setSide(Side.SIDE_BUY)
                .setRestingPriceUnits(100_000L - sequence * 1000L)
                .setLeavesQuantityShares(100L))
            .build();
    return new Input(partition, offset, symbol, sequence, FinalMatchingEventEnvelope.parse(event.toByteArray()));
  }

  private String uuid(long suffix) {
    return String.format(Locale.ROOT, "0198a001-0000-7000-8000-%012d", suffix);
  }

  private String hex(byte[] bytes) {
    return HexFormat.of().formatHex(bytes);
  }

  private record Input(int partition, long offset, String symbol, long sequence,
      FinalMatchingEventEnvelope envelope) {}

  private record Intent(
      ByteString eventId,
      ByteString sourceId,
      ByteString sourceHash,
      String key,
      String topic,
      ByteString payload,
      long timestamp) {}

  private record Assignment(String member, int generation, Set<Integer> partitions) {}

  private record Replica(int index, Map<Integer, Assignment> assignments,
      AtomicReference<Map<Integer, List<Input>>> plan, CountDownLatch completed) {}
}
