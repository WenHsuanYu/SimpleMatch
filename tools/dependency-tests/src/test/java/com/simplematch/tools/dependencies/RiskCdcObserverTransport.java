package com.simplematch.tools.dependencies;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.simplematch.riskservice.cdc.CdcDeliveryObservation;
import com.simplematch.riskservice.cdc.CdcDeliveryObservationResult;
import com.simplematch.riskservice.cdc.CdcDeliveryProgressStore;
import com.simplematch.riskservice.cdc.CdcDeliverySnapshot;
import com.simplematch.riskservice.cdc.KafkaCdcDeliveryListener;
import com.simplematch.riskservice.config.RiskCdcDeliveryListenerConfiguration;
import com.simplematch.riskservice.store.JdbcCdcDeliveryProgressStore;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;

/**
 * Exercises the production Risk CDC listener against real disposable Connect, Kafka, and
 * PostgreSQL. Observations and consumer-group commits are inspected through separate clients.
 */
final class RiskCdcObserverTransport {
  private static final String TOPIC = "matching.commands";
  private static final Duration OBSERVATION_DEADLINE = Duration.ofSeconds(90);
  private static final Duration COMMIT_DEADLINE = Duration.ofSeconds(25);
  private static final Duration STOP_DEADLINE = Duration.ofSeconds(30);

  enum ConflictKind { PAYLOAD, TOPIC, PARTITION }

  void verify(ConflictKind conflict) throws Exception {
    final var environment = new CdcEnvironment(1);
    final CdcRunEvidence evidence;
    try (environment; var credentials = new CriticalCdcProvisioner()) {
      environment.start(credentials);
      evidence = new CdcRunEvidence(environment);
      evidence.capture(new ObjectMapper().createObjectNode()
          .put("scenario", "risk-observer-transport").put("conflict_kind", conflict.name()));
      final var runtime = credentials.runtimeSource(environment.postgres, CdcOwner.RISK);
      final JdbcTemplate jdbc = new JdbcTemplate(runtime);
      assertEquals(
          "risk_service_runtime", jdbc.queryForObject("SELECT session_user", String.class));
      assertEquals(false, jdbc.queryForObject(
          "SELECT has_table_privilege(current_user, 'risk_service.outbox', 'UPDATE')",
          Boolean.class));
      final var durable = new JdbcCdcDeliveryProgressStore(jdbc);
      final var gated = new GatedStore(durable);
      final String group = "risk-cdc-observer-" + UUID.randomUUID();

      try (var physical = publicationReader(environment.bootstrap());
          var committed = groupInspector(environment.bootstrap(), group);
          var producer = duplicateProducer(environment.bootstrap())) {
        final CdcOutbox outbox = new CdcOutbox(runtime);
        final UUID firstId = insertedEvent(outbox, "risk-observer-first", 1);
        outbox.assertRiskAppendOnlyBeforeObservation(firstId);
        final ConsumerRecord<String, byte[]> first =
            awaitPhysical(physical, firstId, 0);
        final TopicPartition partition = new TopicPartition(first.topic(), first.partition());
        assertEquals(1, first.partition(), "Risk fixture must use one stable partition");
        final Gate firstGate = gated.blockAfterPersist(firstId, false);
        assertNull(committedOffset(committed, partition), "New observer group has no prior commit");

        observerContext(environment.bootstrap(), group, TOPIC, gated)
            .run(context -> {
              assertNull(context.getStartupFailure(),
                  () -> "Risk observer context failed: " + context.getStartupFailure());
              final var registry = context.getBean(KafkaListenerEndpointRegistry.class);
              assertEquals(1, registry.getListenerContainers().size());
              final MessageListenerContainer container =
                  registry.getListenerContainers().iterator().next();
              try {
                observeBeforeAck(jdbc, committed, partition, first, firstGate);
                replayAfterPreAckFailure(
                    outbox, physical, jdbc, committed, partition, gated, container);
                acceptLaterPhysicalDuplicate(
                    producer, committed, jdbc, partition, first, gated);
              } catch (Exception failure) {
                throw new AssertionError("Real Risk CDC observer transport failed", failure);
              } finally {
                firstGate.release();
              }
            });
        rejectConflictingPhysicalEnvelope(environment.bootstrap(), group, producer,
            committed, jdbc, first, conflict);
      }
    }
    evidence.complete(environment, List.of());
  }

  private static ApplicationContextRunner observerContext(
      String bootstrap, String group, String topic, GatedStore gated) {
    return new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(KafkaAutoConfiguration.class))
            .withUserConfiguration(
                KafkaObserverConfiguration.class, RiskCdcDeliveryListenerConfiguration.class)
            .withBean(CdcDeliveryProgressStore.class, () -> gated)
            .withBean(
                KafkaCdcDeliveryListener.class,
                () -> new KafkaCdcDeliveryListener(gated, Clock.systemUTC()))
            .withPropertyValues(
                "spring.kafka.bootstrap-servers=" + bootstrap,
                "spring.kafka.consumer.enable-auto-commit=false",
                "spring.kafka.consumer.auto-offset-reset=earliest",
                "spring.kafka.consumer.key-deserializer="
                    + StringDeserializer.class.getName(),
                "spring.kafka.consumer.value-deserializer="
                    + ByteArrayDeserializer.class.getName(),
                "spring.kafka.consumer.properties.isolation.level=read_committed",
                "spring.kafka.listener.ack-mode=manual_immediate",
                "simplematch.kafka.topics.matching-commands=" + topic,
                "simplematch.risk-service.cdc-delivery.enabled=true",
                "simplematch.risk-service.cdc-delivery.consumer-group=" + group);
  }

  private static void observeBeforeAck(
      JdbcTemplate jdbc,
      KafkaConsumer<String, byte[]> committed,
      TopicPartition partition,
      ConsumerRecord<String, byte[]> first,
      Gate gate) throws Exception {
    gate.awaitPersisted();
    assertEquals(CdcDeliveryObservationResult.RECORDED, gate.result());
    assertObservation(jdbc, gate.eventId(), partition, first.offset());
    assertNull(committedOffset(committed, partition),
        "Kafka committed an offset before the Risk observation returned");
    gate.release();
    awaitCommitted(committed, partition, first.offset() + 1);
  }

  private static void replayAfterPreAckFailure(
      CdcOutbox outbox,
      KafkaConsumer<String, byte[]> physical,
      JdbcTemplate jdbc,
      KafkaConsumer<String, byte[]> committed,
      TopicPartition partition,
      GatedStore gated,
      MessageListenerContainer container) throws Exception {
    container.pause();
    await(container::isContainerPaused, COMMIT_DEADLINE,
        "Risk observer did not pause before staging the callback failure");
    final UUID secondId = insertedEvent(outbox, "risk-observer-crash-window", 1);
    final Gate gate = gated.blockAfterPersist(secondId, true);
    withGateRelease(gate, () -> {
      final ConsumerRecord<String, byte[]> second =
          awaitPhysical(physical, secondId, partitionOffset(committed, partition));
      assertEquals(partition.partition(), second.partition());
      container.resume();
      gate.awaitPersisted();
      assertEquals(CdcDeliveryObservationResult.RECORDED, gate.result());
      assertObservation(jdbc, secondId, partition, second.offset());
      assertEquals(second.offset(), committedOffset(committed, partition),
          "Pre-ACK failure fixture advanced the Kafka observer group");

      // Stop the listener while the callback remains blocked after the DB commit.
      // This controlled pre-ACK failure does not simulate a process SIGKILL.
      final CountDownLatch stopped = new CountDownLatch(1);
      container.stop(stopped::countDown);
      gate.release();
      assertTrue(stopped.await(STOP_DEADLINE.toMillis(), TimeUnit.MILLISECONDS),
          "Risk observer did not stop after its controlled pre-ACK failure");
      assertEquals(second.offset(), committedOffset(committed, partition),
          "Kafka committed the failed callback");
      container.start();
      awaitCommitted(committed, partition, second.offset() + 1);
      assertEquals(
          new Observed(secondId, partition, second.offset(),
              CdcDeliveryObservationResult.ALREADY_RECORDED),
          gated.lastObservation(),
          "The same-group replay must revalidate the durable observation");
      assertObservation(jdbc, secondId, partition, second.offset());
      assertEquals(1L, observationCount(jdbc, secondId),
          "Kafka replay created more than one durable observation");
    });
  }

  @FunctionalInterface
  interface GateOperation {
    void run() throws Exception;
  }

  static void withGateRelease(Gate gate, GateOperation operation) throws Exception {
    try {
      operation.run();
    } finally {
      gate.release();
    }
  }

  private static void acceptLaterPhysicalDuplicate(
      KafkaProducer<String, byte[]> producer,
      KafkaConsumer<String, byte[]> committed,
      JdbcTemplate jdbc,
      TopicPartition partition,
      ConsumerRecord<String, byte[]> original,
      GatedStore gated) throws Exception {
    final long newOffset = publish(producer, original, original.value());
    assertTrue(newOffset > original.offset(), "Duplicate must have a distinct physical offset");
    awaitCommitted(committed, partition, newOffset + 1);
    final UUID eventId = eventId(original);
    assertEquals(
        new Observed(eventId, partition, newOffset, CdcDeliveryObservationResult.ALREADY_RECORDED),
        gated.lastObservation(),
        "The later physical offset must be accepted as an exact duplicate");
    assertObservation(jdbc, eventId, partition, original.offset());
    assertEquals(1L, observationCount(jdbc, eventId),
        "A later Kafka offset must not create another event observation");
  }

  private static void rejectConflictingPhysicalEnvelope(
      String bootstrap,
      String group,
      KafkaProducer<String, byte[]> producer,
      KafkaConsumer<String, byte[]> committed,
      JdbcTemplate jdbc,
      ConsumerRecord<String, byte[]> original,
      ConflictKind conflict) throws Exception {
    final var source = new TopicPartition(original.topic(), original.partition());
    final var destination = switch (conflict) {
      case PAYLOAD -> source;
      // This alternate topic is empty in the isolated Risk fixture; keep the partition unchanged.
      case TOPIC -> new TopicPartition("account.lifecycle", original.partition());
      case PARTITION -> new TopicPartition(original.topic(), original.partition() + 1);
    };
    final UUID id = eventId(original);
    final String fingerprint = observationFingerprint(jdbc, id);
    assertNotNull(fingerprint);
    assertEquals(64, fingerprint.length());
    final Long sourceBefore = committedOffset(committed, source);
    assertNotNull(sourceBefore);
    final Long before = committedOffset(committed, destination);
    final byte[] payload = original.value().clone();
    if (conflict == ConflictKind.PAYLOAD) {
      payload[0] ^= 0x01;
    }
    final long invalidOffset = publish(producer, original, destination, payload);
    assertEquals(before == null ? 0L : before.longValue(), invalidOffset,
        "Conflict must be the next unread record in its physical partition");
    final var gated = new GatedStore(new JdbcCdcDeliveryProgressStore(jdbc));
    observerContext(bootstrap, group, destination.topic(), gated).run(context -> {
      assertNull(context.getStartupFailure());
      final var registry = context.getBean(KafkaListenerEndpointRegistry.class);
      assertEquals(1, registry.getListenerContainers().size());
      final var container = registry.getListenerContainers().iterator().next();
      try {
        gated.awaitConflict();
        assertEquals(new Observed(id, destination, invalidOffset,
            CdcDeliveryObservationResult.CONFLICT), gated.lastObservation());
        assertTrue(waitUntil(() -> !container.isRunning(), COMMIT_DEADLINE),
            "Risk observer did not stop at the conflicting Kafka envelope");
        assertEquals(before, committedOffset(committed, destination),
            "Conflict advanced its physical partition's committed-next offset");
        assertEquals(sourceBefore, committedOffset(committed, source),
            "Conflict changed the original partition's committed-next offset");
        assertObservation(jdbc, id, source, original.offset());
        assertEquals(fingerprint, observationFingerprint(jdbc, id));
      } catch (InterruptedException failure) {
        Thread.currentThread().interrupt();
        throw new AssertionError("Risk conflict verification interrupted", failure);
      }
    });
  }

  private static long publish(
      KafkaProducer<String, byte[]> producer,
      ConsumerRecord<String, byte[]> original,
      byte[] payload) throws Exception {
    return publish(producer, original,
        new TopicPartition(original.topic(), original.partition()), payload);
  }

  private static long publish(
      KafkaProducer<String, byte[]> producer,
      ConsumerRecord<String, byte[]> original,
      TopicPartition destination,
      byte[] payload) throws Exception {
    return producer.send(
            new ProducerRecord<>(
                destination.topic(), destination.partition(), original.timestamp(),
                original.key(), payload, original.headers()))
        .get(10, TimeUnit.SECONDS)
        .offset();
  }

  private static UUID insertedEvent(CdcOutbox outbox, String identity, int version)
      throws Exception {
    return UUID.fromString(outbox.insert(CdcOwner.RISK, identity, version)
        .path("inserted_event_id").asText());
  }

  private static ConsumerRecord<String, byte[]> awaitPhysical(
      KafkaConsumer<String, byte[]> reader, UUID eventId, long firstOffset) {
    final TopicPartition partition = new TopicPartition(TOPIC, 1);
    reader.assign(List.of(partition));
    reader.seek(partition, firstOffset);
    final Instant deadline = Instant.now().plus(OBSERVATION_DEADLINE);
    while (Instant.now().isBefore(deadline)) {
      for (var record : reader.poll(Duration.ofMillis(250))) {
        final Header id = record.headers().lastHeader("id");
        if (id != null
            && Objects.equals(eventId.toString(),
                new String(id.value(), StandardCharsets.UTF_8))) {
          return record;
        }
      }
    }
    throw new AssertionError("No actual Debezium Kafka publication for event " + eventId);
  }

  private static UUID eventId(ConsumerRecord<String, byte[]> record) {
    final Header id = record.headers().lastHeader("id");
    assertNotNull(id, "Kafka record lacks Debezium event id");
    return UUID.fromString(new String(id.value(), StandardCharsets.UTF_8));
  }

  private static KafkaConsumer<String, byte[]> publicationReader(String bootstrap) {
    return new KafkaConsumer<>(Map.of(
        ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
        ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName(),
        ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName(),
        ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false",
        ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none",
        ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed"));
  }

  private static KafkaConsumer<String, byte[]> groupInspector(String bootstrap, String group) {
    return new KafkaConsumer<>(Map.of(
        ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
        ConsumerConfig.GROUP_ID_CONFIG, group,
        ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName(),
        ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName(),
        ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false"));
  }

  private static KafkaProducer<String, byte[]> duplicateProducer(String bootstrap) {
    return new KafkaProducer<>(Map.of(
        ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
        ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName(),
        ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName(),
        ProducerConfig.ACKS_CONFIG, "all"));
  }

  private static Long committedOffset(
      KafkaConsumer<String, byte[]> inspector, TopicPartition partition) {
    final OffsetAndMetadata result =
        inspector.committed(Set.of(partition), Duration.ofSeconds(5)).get(partition);
    return result == null ? null : result.offset();
  }

  private static long partitionOffset(
      KafkaConsumer<String, byte[]> committed, TopicPartition partition) {
    final Long offset = committedOffset(committed, partition);
    assertNotNull(offset);
    return offset;
  }

  private static void awaitCommitted(
      KafkaConsumer<String, byte[]> committed, TopicPartition partition, long expected) {
    await(() -> Objects.equals(expected, committedOffset(committed, partition)),
        COMMIT_DEADLINE, "Observer group did not commit next offset " + expected);
  }

  private static long observationCount(JdbcTemplate jdbc, UUID eventId) {
    return jdbc.queryForObject(
        "SELECT count(*) FROM risk_service.cdc_delivery_observation WHERE event_id = ?",
        Long.class, eventId);
  }

  private static void assertObservation(
      JdbcTemplate jdbc, UUID eventId, TopicPartition partition, long offset) {
    assertEquals(1L, observationCount(jdbc, eventId));
    assertEquals(offset, jdbc.queryForObject(
        "SELECT kafka_offset FROM risk_service.cdc_delivery_observation WHERE event_id = ?",
        Long.class, eventId));
    assertEquals(partition.partition(), jdbc.queryForObject(
        "SELECT partition_id FROM risk_service.cdc_delivery_observation WHERE event_id = ?",
        Integer.class, eventId));
    assertEquals(partition.topic(), jdbc.queryForObject(
        "SELECT topic FROM risk_service.cdc_delivery_observation WHERE event_id = ?",
        String.class, eventId));
    final String expectedFingerprint =
        jdbc.queryForObject(
            """
            SELECT encode(risk_service.cdc_outbox_envelope_sha256(o), 'hex')
            FROM risk_service.outbox o WHERE event_id = ?
            """,
            String.class,
            eventId);
    assertEquals(expectedFingerprint, observationFingerprint(jdbc, eventId));
  }

  private static String observationFingerprint(JdbcTemplate jdbc, UUID eventId) {
    return jdbc.queryForObject(
        "SELECT encode(envelope_sha256, 'hex') FROM risk_service.cdc_delivery_observation "
            + "WHERE event_id = ?", String.class, eventId);
  }

  private static void await(BooleanSupplier ready, Duration duration, String failure) {
    assertTrue(waitUntil(ready, duration), failure);
  }

  private static boolean waitUntil(BooleanSupplier ready, Duration duration) {
    final Instant deadline = Instant.now().plus(duration);
    while (Instant.now().isBefore(deadline)) {
      if (ready.getAsBoolean()) {
        return true;
      }
      try {
        Thread.sleep(50);
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new AssertionError("Observer verification interrupted", interrupted);
      }
    }
    return ready.getAsBoolean();
  }

  @Configuration(proxyBeanMethods = false)
  @EnableKafka
  static class KafkaObserverConfiguration {}

  private record Observed(
      UUID eventId, TopicPartition partition, long offset, CdcDeliveryObservationResult result) {}

  private static final class GatedStore implements CdcDeliveryProgressStore {
    private final CdcDeliveryProgressStore delegate;
    private final AtomicReference<Gate> gate = new AtomicReference<>();
    private final AtomicReference<Observed> lastObservation = new AtomicReference<>();
    private final CountDownLatch conflict = new CountDownLatch(1);

    GatedStore(CdcDeliveryProgressStore delegate) {
      this.delegate = delegate;
    }

    Gate blockAfterPersist(UUID eventId, boolean fail) {
      final Gate next = new Gate(eventId, fail);
      gate.set(next);
      return next;
    }

    @Override
    public CdcDeliveryObservationResult observe(CdcDeliveryObservation observation) {
      final CdcDeliveryObservationResult result = delegate.observe(observation);
      lastObservation.set(
          new Observed(observation.eventId(), new TopicPartition(observation.position().topic(),
              observation.position().partition()), observation.position().offset(), result));
      if (result == CdcDeliveryObservationResult.CONFLICT) {
        conflict.countDown();
      }
      final Gate current = gate.get();
      if (current != null && current.eventId().equals(observation.eventId())
          && gate.compareAndSet(current, null)) {
        current.complete(result);
        current.awaitRelease();
        if (current.fail()) {
          throw new IllegalStateException("Controlled failure after durable Risk observation");
        }
      }
      return result;
    }

    void awaitConflict() throws InterruptedException {
      assertTrue(conflict.await(COMMIT_DEADLINE.toMillis(), TimeUnit.MILLISECONDS),
          "Risk observer did not receive the conflicting physical Kafka envelope");
    }

    Observed lastObservation() {
      return lastObservation.get();
    }

    @Override
    public CdcDeliverySnapshot refresh(String metricName, String topic, long measuredAtUnixMs) {
      return delegate.refresh(metricName, topic, measuredAtUnixMs);
    }
  }

  static final class Gate {
    private final UUID eventId;
    private final boolean fail;
    private final CountDownLatch persisted = new CountDownLatch(1);
    private final CountDownLatch released = new CountDownLatch(1);
    private final AtomicReference<CdcDeliveryObservationResult> result = new AtomicReference<>();

    Gate(UUID eventId, boolean fail) {
      this.eventId = eventId;
      this.fail = fail;
    }

    UUID eventId() {
      return eventId;
    }

    boolean fail() {
      return fail;
    }

    void complete(CdcDeliveryObservationResult outcome) {
      result.set(outcome);
      persisted.countDown();
    }

    void awaitPersisted() throws InterruptedException {
      assertTrue(persisted.await(COMMIT_DEADLINE.toMillis(), TimeUnit.MILLISECONDS),
          "Risk observation was not durable before the callback could acknowledge");
    }

    CdcDeliveryObservationResult result() {
      return result.get();
    }

    void awaitRelease() {
      try {
        assertTrue(released.await(COMMIT_DEADLINE.toMillis(), TimeUnit.MILLISECONDS),
            "Risk observer gate was not released");
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new AssertionError("Risk observer gate interrupted", interrupted);
      }
    }

    void release() {
      released.countDown();
    }
  }
}
