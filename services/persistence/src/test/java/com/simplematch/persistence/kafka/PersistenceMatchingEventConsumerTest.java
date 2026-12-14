package com.simplematch.persistence.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import com.simplematch.config.delivery.CriticalConsumerOperationalStatusProvider;
import com.simplematch.config.delivery.CriticalDeliveryController;
import com.simplematch.config.delivery.DeliveryPosition;
import com.simplematch.config.delivery.KafkaMatchingReadCursor;
import com.simplematch.config.delivery.QuarantineEvidence;
import com.simplematch.config.delivery.QuarantineStore;
import com.simplematch.contracts.matching.runtime.v1.MatchingEvent;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.persistence.config.PersistenceMatchingEventConsumerConfiguration;
import com.simplematch.persistence.matching.MatchingEventPersistenceApplicationService;
import com.simplematch.persistence.matching.MatchingEventPersistenceHandler;
import com.simplematch.persistence.matching.MatchingEventPersistenceOutcome;
import com.simplematch.persistence.store.JdbcMatchingEventStore;
import com.simplematch.persistence.support.PersistenceTestDatabase;
import com.simplematch.tools.postgresql.PostgresPrincipals.Principal;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.convert.ApplicationConversionService;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.boot.health.contributor.Status;
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration;
import org.springframework.boot.micrometer.observation.autoconfigure.ObservationAutoConfiguration;
import org.springframework.boot.micrometer.tracing.autoconfigure.MicrometerTracingAutoConfiguration;
import org.springframework.boot.micrometer.tracing.opentelemetry.autoconfigure.OpenTelemetryTracingAutoConfiguration;
import org.springframework.boot.opentelemetry.autoconfigure.OpenTelemetrySdkAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionExecution;
import org.springframework.transaction.TransactionExecutionListener;
import org.springframework.transaction.annotation.EnableTransactionManagement;

/** Verifies native final-event bytes reach Persistence's real application transaction. */
@EmbeddedKafka(partitions = 5, topics = "matching.events")
class PersistenceMatchingEventConsumerTest {
  private static final Clock CLOCK =
      Clock.fixed(Instant.parse("2026-08-11T00:00:00Z"), ZoneOffset.UTC);
  private static final String EVENT_ID_HEX =
      "436c95c15c97744324aaaf0cfd6cd27b371839e944df9ae40ebab37a207cbb6f";
  private static final byte[] EVENT_ID = HexFormat.of().parseHex(EVENT_ID_HEX);
  private static final String ABORTED_TRACE = "abcdef1234567890abcdef1234567890";
  private static final String COMMITTED_TRACE = "1234567890abcdef1234567890abcdef";
  private static final String PARENT_SPAN = "1234567890abcdef";

  @Test
  @Timeout(120)
  void transactionalHistoryUsesDurableReadOrderInsteadOfPhysicalAdjacency(
      EmbeddedKafkaBroker broker) throws Exception {
    final String topic = "matching.events.transactional-persistence";
    broker.addTopics(topic);
    final var partition = new TopicPartition(topic, 0);
    final String group = "persistence-transactional-" + UUID.randomUUID();
    try (var database = new PersistenceTestDatabase();
        var producer = new KafkaProducer<byte[], byte[]>(Map.of(
            "bootstrap.servers", broker.getBrokersAsString(),
            "transactional.id", group), new ByteArraySerializer(), new ByteArraySerializer());
        var inspector = brokerConsumer(broker, group)) {
      database.install();
      final var runtime = database.source(Principal.PERSISTENCE_RUNTIME);
      final var observer = new JdbcTemplate(runtime);
      final var original = MatchingEvent.parseFrom(nativeTradePayload());
      final byte[] aborted = original.toBuilder().setTradeExecuted(
          original.getTradeExecuted().toBuilder()
              .setPriceUnits(original.getTradeExecuted().getPriceUnits() + 1))
          .build().toByteArray();
      producer.initTransactions();
      producer.beginTransaction();
      assertThat(producer.send(tracedRecord(topic, aborted, ABORTED_TRACE))
          .get(10, TimeUnit.SECONDS).offset()).isZero();
      producer.abortTransaction();
      for (long offset : new long[] {2L, 4L}) {
        producer.beginTransaction();
        assertThat(producer.send(tracedRecord(topic, nativeTradePayload(), COMMITTED_TRACE))
            .get(10, TimeUnit.SECONDS).offset()).isEqualTo(offset);
        producer.commitTransaction();
      }
      listenerContext(broker, group, runtime, new DataSourceTransactionManager(runtime))
          .withConfiguration(AutoConfigurations.of(ObservationAutoConfiguration.class,
              MicrometerTracingAutoConfiguration.class, OpenTelemetrySdkAutoConfiguration.class,
              OpenTelemetryTracingAutoConfiguration.class))
          .withBean(InMemorySpanExporter.class, InMemorySpanExporter::create)
          .withPropertyValues("simplematch.persistence.matching-events.topic=" + topic,
              "SIMPLEMATCH_OTEL_ENABLED=true", "management.opentelemetry.enabled=true",
              "management.tracing.sampling.probability=1.0",
              "management.tracing.export.otlp.enabled=false")
          .run(context -> {
            assertThat(context).hasNotFailed();
            await(() -> committedOffset(inspector, partition) == 5L);
            assertCommittedTrade(observer, 4);
            assertThat(observer.queryForObject(
                "SELECT price_units FROM persistence.trades", Long.class))
                .isEqualTo(original.getTradeExecuted().getPriceUnits());
            final var health = context.getBean(PersistenceMatchingEventsHealthIndicator.class);
            final var status = context.getBean(PersistenceMatchingEventStatus.class);
            final var provider = context.getBean(CriticalConsumerOperationalStatusProvider.class);
            final var restored = Map.of(0, 5L, 1, 0L, 2, 0L, 3, 0L, 4, 0L);
            await(() -> provider.current(status::oldestUnprocessedAgeMillis)
                .committedOffsets().equals(restored));
            assertThat(health.health().getStatus()).isEqualTo(Status.UP);
            assertThat(provider.current(status::oldestUnprocessedAgeMillis).sourceTopicId())
                .isNotBlank();
            final var exporter = context.getBean(InMemorySpanExporter.class);
            await(() -> exporter.getFinishedSpanItems().stream()
                .anyMatch(span -> COMMITTED_TRACE.equals(span.getTraceId())));
            assertThat(context.getBean(SdkTracerProvider.class).forceFlush()
                .join(5, TimeUnit.SECONDS).isSuccess()).isTrue();
            assertThat(exporter.getFinishedSpanItems())
                .noneMatch(span -> ABORTED_TRACE.equals(span.getTraceId()))
                .anySatisfy(span -> {
                  assertThat(span.getTraceId()).isEqualTo(COMMITTED_TRACE);
                  assertThat(span.getParentSpanId()).isEqualTo(PARENT_SPAN);
                  assertThat(span.getKind().name()).isEqualTo("CONSUMER");
                  assertThat(span.getName()).contains(topic);
                })
                .allSatisfy(span -> assertThat(span.getName() + span.getAttributes()
                    + span.getEvents()).doesNotContain(EVENT_ID_HEX));
            final var container = context.getBean(KafkaListenerEndpointRegistry.class)
                .getListenerContainer(PersistenceMatchingEventConsumer.MATCHING_LISTENER_ID);
            container.stop();
            assertThat(context.getBean(KafkaMatchingReadCursor.class).verifiedProgress()).isEmpty();
            assertThat(health.health().getStatus()).isEqualTo(Status.OUT_OF_SERVICE);
            assertThat(provider.current(status::oldestUnprocessedAgeMillis).committedOffsets())
                .isEmpty();
            container.start();
            await(() -> provider.current(status::oldestUnprocessedAgeMillis)
                .committedOffsets().equals(restored));
            assertThat(health.health().getStatus()).isEqualTo(Status.UP);
          });
    }
  }

  @Test
  @Timeout(120)
  void nativeTradeRollbackAndReplayCommitOnlyAfterPostgres(EmbeddedKafkaBroker broker)
      throws Exception {
    final TopicPartition partition = new TopicPartition("matching.events", 0);
    final String group = "persistence-test-" + UUID.randomUUID();
    try (var database = new PersistenceTestDatabase();
        var producer = new KafkaProducer<>(
            Map.of("bootstrap.servers", broker.getBrokersAsString()),
            new ByteArraySerializer(), new ByteArraySerializer());
        var inspector = brokerConsumer(broker, group)) {
      assertThat(database.install()).isEqualTo(2);
      final var runtime = database.source(Principal.PERSISTENCE_RUNTIME);
      final var observer = new JdbcTemplate(database.source(Principal.PERSISTENCE_RUNTIME));
      assertThat(observer.queryForObject("SELECT current_user", String.class))
          .isEqualTo(Principal.PERSISTENCE_RUNTIME.role());
      final var migrator = new JdbcTemplate(database.source(Principal.PERSISTENCE_MIGRATOR));
      migrator.execute(
          """
          ALTER TABLE persistence.matching_consumer_progress
          ADD CONSTRAINT fixture_reject_progress
          CHECK (last_processed_offset = -1 OR last_processed_offset > 0)
          """);
      assertThat(producer.send(new ProducerRecord<>(
          partition.topic(), partition.partition(), EVENT_ID, nativeTradePayload()))
          .get(10, TimeUnit.SECONDS).offset()).isZero();

      final var transactionManager = new DataSourceTransactionManager(runtime);
      listenerContext(broker, group, runtime, transactionManager)
          .run(context -> {
            assertThat(context).hasNotFailed();
            final var status = context.getBean(PersistenceMatchingEventStatus.class);
            final var position = new DeliveryPosition(partition.topic(), partition.partition(), 0);
            await(() -> status.quarantinePosition().filter(position::equals).isPresent());
            assertThat(inspector.committed(Set.of(partition), Duration.ofSeconds(2)).get(partition))
                .isNull();
            assertThat(
                    observer.queryForObject(
                        """
                        SELECT reason FROM persistence.matching_consumer_quarantines
                        WHERE partition_id=0 AND offset_value=0 AND status='QUARANTINED'
                        """,
                        String.class))
                .contains("fixture_reject_progress");
            assertFactCounts(observer, 0, 0, 0, 0, 5);
            context
                .getBean(KafkaListenerEndpointRegistry.class)
                .getListenerContainers()
                .forEach(container -> container.stop());
            migrator.execute(
                """
                ALTER TABLE persistence.matching_consumer_progress
                DROP CONSTRAINT fixture_reject_progress
                """);
            context
                .getBean(PersistenceMatchingEventConsumer.class)
                .resume(position, CLOCK.millis());
          });

      // The real transaction manager signals after physical commit but before the
      // application handler returns to the listener's actual Kafka acknowledgment.
      final var gates = List.of(new CommitGate(), new CommitGate());
      final var successfulCommits = new AtomicInteger();
      final var replayManager = new DataSourceTransactionManager(runtime);
      replayManager.setTransactionExecutionListeners(List.of(new TransactionExecutionListener() {
        @Override
        public void afterCommit(TransactionExecution transaction, Throwable failure) {
          if (failure == null) {
            final int index = successfulCommits.getAndIncrement();
            if (index < gates.size()) {
              gates.get(index).observe();
            }
          }
        }
      }));
      listenerContext(broker, group, runtime, replayManager)
          .run(context -> {
            try {
              assertThat(context).hasNotFailed();
              gates.getFirst().awaitCommit();
              assertCommittedTrade(observer, 0);
              assertThat(
                      inspector.committed(Set.of(partition), Duration.ofSeconds(2)).get(partition))
                  .isNull();
              gates.getFirst().release();
              await(() -> committedOffset(inspector, partition) == 1L);
              assertThat(
                      producer
                          .send(
                              new ProducerRecord<>(
                                  partition.topic(),
                                  partition.partition(),
                                  EVENT_ID,
                                  nativeTradePayload()))
                          .get(10, TimeUnit.SECONDS)
                          .offset())
                  .isEqualTo(1);
              gates.getLast().awaitCommit();
              assertCommittedTrade(observer, 1);
              assertThat(committedOffset(inspector, partition)).isEqualTo(1);
              gates.getLast().release();
              await(() -> committedOffset(inspector, partition) == 2L);
            } finally {
              gates.forEach(CommitGate::release);
            }

            final var original = MatchingEvent.parseFrom(nativeTradePayload());
            final byte[] conflicting =
                original.toBuilder()
                    .setTradeExecuted(
                        original.getTradeExecuted().toBuilder()
                            .setPriceUnits(original.getTradeExecuted().getPriceUnits() + 1))
                    .build()
                    .toByteArray();
            assertThat(
                    producer
                        .send(
                            new ProducerRecord<>(
                                partition.topic(), partition.partition(), EVENT_ID, conflicting))
                        .get(10, TimeUnit.SECONDS)
                        .offset())
                .isEqualTo(2);
            final var conflict = new DeliveryPosition(partition.topic(), partition.partition(), 2);
            final var status = context.getBean(PersistenceMatchingEventStatus.class);
            await(() -> status.quarantinePosition().filter(conflict::equals).isPresent());
            assertThat(committedOffset(inspector, partition)).isEqualTo(2);
            assertCommittedTrade(observer, 1);
            assertThat(
                    observer.queryForObject(
                        """
                        SELECT reason FROM persistence.matching_consumer_quarantines
                        WHERE partition_id=0 AND offset_value=2 AND status='QUARANTINED'
                        """,
                        String.class))
                .contains("matching event identity has conflicting payload bytes");
            assertThat(
                    observer.queryForObject(
                        "SELECT price_units FROM persistence.trades", Long.class))
                .isEqualTo(original.getTradeExecuted().getPriceUnits());
            assertThat(successfulCommits).hasValue(2);
          });
    }
  }

  private ApplicationContextRunner listenerContext(
      EmbeddedKafkaBroker broker, String group, DriverManagerDataSource runtime,
      DataSourceTransactionManager transactions) {
    return new ApplicationContextRunner()
        .withInitializer(context -> {
          context.getBeanFactory()
              .setConversionService(ApplicationConversionService.getSharedInstance());
          try {
            for (var source : new YamlPropertySourceLoader().load(
                "persistence-config", new ClassPathResource("application.yaml"))) {
              context.getEnvironment().getPropertySources().addLast(source);
            }
          } catch (IOException failure) {
            throw new UncheckedIOException(failure);
          }
        })
        .withConfiguration(AutoConfigurations.of(KafkaAutoConfiguration.class))
        .withUserConfiguration(PersistenceMatchingEventConsumerConfiguration.class,
            TransactionConfiguration.class, MatchingEventPersistenceApplicationService.class,
            JdbcMatchingEventStore.class)
        .withPropertyValues(
            "spring.kafka.bootstrap-servers=" + broker.getBrokersAsString(),
            "spring.kafka.consumer.group-id=" + group,
            "simplematch.persistence.matching-events.enabled=true",
            "simplematch.persistence.matching-events.maximum-attempts=1",
            "simplematch.matching.topology-profile=LOCAL_5_400")
        .withBean(JdbcTemplate.class, () -> new JdbcTemplate(runtime))
        .withBean(Clock.class, () -> CLOCK)
        .withBean(PlatformTransactionManager.class, () -> transactions);
  }

  private static ProducerRecord<byte[], byte[]> tracedRecord(
      String topic, byte[] value, String traceId) {
    final var record = new ProducerRecord<>(topic, 0, EVENT_ID, value);
    record.headers().add("traceparent", ("00-" + traceId + "-" + PARENT_SPAN + "-01")
        .getBytes(StandardCharsets.US_ASCII));
    return record;
  }

  @Configuration(proxyBeanMethods = false)
  @EnableTransactionManagement
  static class TransactionConfiguration {}

  private KafkaConsumer<byte[], byte[]> brokerConsumer(EmbeddedKafkaBroker broker, String group) {
    return new KafkaConsumer<>(Map.of(
        "bootstrap.servers", broker.getBrokersAsString(),
        "group.id", group, "enable.auto.commit", false,
        "auto.offset.reset", "earliest"),
        new ByteArrayDeserializer(), new ByteArrayDeserializer());
  }

  private static long committedOffset(
      KafkaConsumer<byte[], byte[]> inspector, TopicPartition partition) {
    final var committed =
        inspector.committed(Set.of(partition), Duration.ofSeconds(2)).get(partition);
    return committed == null ? -1 : committed.offset();
  }

  private static void await(BooleanSupplier condition) throws InterruptedException {
    final long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
    while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
      Thread.sleep(50);
    }
    assertThat(condition.getAsBoolean()).isTrue();
  }

  private static final class CommitGate {
    private final CountDownLatch committed = new CountDownLatch(1);
    private final CountDownLatch released = new CountDownLatch(1);

    void observe() {
      committed.countDown();
      try {
        if (!released.await(20, TimeUnit.SECONDS)) {
          throw new IllegalStateException("Commit observation was not released");
        }
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException("Interrupted commit observation", interrupted);
      }
    }

    void awaitCommit() throws InterruptedException {
      assertThat(committed.await(15, TimeUnit.SECONDS)).isTrue();
    }

    void release() {
      released.countDown();
    }
  }

  private static void assertCommittedTrade(JdbcTemplate observer, long offset) {
    assertFactCounts(observer, 1, 1, 2, 2, 5);
    assertThat(observer.queryForObject(
        "SELECT last_processed_offset FROM persistence.matching_consumer_progress "
            + "WHERE partition_id=0", Long.class))
        .isEqualTo(offset);
  }

  private static void assertFactCounts(JdbcTemplate observer, int inbox, int trades,
      int fills, int projections, int progress) {
    assertThat(observer.queryForObject(
        "SELECT COUNT(*) FROM persistence.matching_event_inbox", Integer.class)).isEqualTo(inbox);
    assertThat(observer.queryForObject(
        "SELECT COUNT(*) FROM persistence.trades", Integer.class)).isEqualTo(trades);
    assertThat(observer.queryForObject(
        "SELECT COUNT(*) FROM persistence.order_fills", Integer.class)).isEqualTo(fills);
    assertThat(observer.queryForObject(
        "SELECT COUNT(*) FROM persistence.matching_order_projections", Integer.class))
        .isEqualTo(projections);
    assertThat(observer.queryForObject(
        "SELECT COUNT(*) FROM persistence.matching_consumer_progress", Integer.class))
        .isEqualTo(progress);
  }

  @Test
  void liveDeliveryWithoutVerifiedCursorCannotReachPostgresOrAck() throws IOException {
    final MatchingEventPersistenceHandler handler = mock(MatchingEventPersistenceHandler.class);
    final Acknowledgment ack = mock(Acknowledgment.class);
    final Consumer<?, ?> kafka = mockConsumer();
    final var deliveryController = controller(new RecordingQuarantineStore(), 2);
    final var record = record(EVENT_ID);

    assertThatThrownBy(() -> new PersistenceMatchingEventConsumer(
        handler, deliveryController, new PersistenceMatchingEventStatus(),
        MatchingTopologyProfile.LOCAL_5_400, null).onMatchingEvent(record, ack, kafka))
        .isInstanceOf(NullPointerException.class);
    verifyNoInteractions(handler, ack);
  }

  @Test
  void restoredQuarantineStopsDeliveryBeforeApplicationTransaction() throws IOException {
    final RecordingQuarantineStore quarantines = new RecordingQuarantineStore();
    final MatchingEventPersistenceHandler handler = mock(MatchingEventPersistenceHandler.class);
    final CriticalDeliveryController controller = controller(quarantines, 2);
    final DeliveryPosition blocked = new DeliveryPosition("matching.events", 0, 42L);
    controller.restoreQuarantines(List.of(blocked));
    final PersistenceMatchingEventStatus status = new PersistenceMatchingEventStatus();
    status.recordQuarantined(blocked);
    final Acknowledgment acknowledgment = mock(Acknowledgment.class);
    final Consumer<?, ?> kafkaConsumer = mockConsumer();
    final PersistenceMatchingEventConsumer matchingConsumer =
        new PersistenceMatchingEventConsumer(
            handler, controller, status, MatchingTopologyProfile.LOCAL_5_400,
            mock(KafkaMatchingReadCursor.class));
    final TopicPartition topicPartition = new TopicPartition("matching.events", 0);

    matchingConsumer.onRawMatchingEvent(record(EVENT_ID), acknowledgment, kafkaConsumer);

    verify(kafkaConsumer).seek(topicPartition, 42L);
    verify(kafkaConsumer).pause(List.of(topicPartition));
    verify(acknowledgment, never()).acknowledge();
    verifyNoInteractions(handler);
  }

  @Test
  void quarantinesWhenTheKafkaKeyDisagreesWithNativePayloadIdentity() throws IOException {
    final RecordingQuarantineStore quarantines = new RecordingQuarantineStore();
    final MatchingEventPersistenceHandler handler = mock(MatchingEventPersistenceHandler.class);
    final Acknowledgment acknowledgment = mock(Acknowledgment.class);
    final Consumer<?, ?> kafkaConsumer = mockConsumer();
    final PersistenceMatchingEventConsumer matchingConsumer =
        new PersistenceMatchingEventConsumer(
            handler,
            controller(quarantines, 2),
            new PersistenceMatchingEventStatus(),
            MatchingTopologyProfile.LOCAL_5_400, mock(KafkaMatchingReadCursor.class));
    final ConsumerRecord<byte[], byte[]> record = record(new byte[32]);
    final TopicPartition topicPartition = new TopicPartition("matching.events", 0);

    matchingConsumer.onRawMatchingEvent(record, acknowledgment, kafkaConsumer);
    matchingConsumer.onRawMatchingEvent(record, acknowledgment, kafkaConsumer);

    verify(kafkaConsumer).seek(topicPartition, 42L);
    verify(kafkaConsumer).pause(List.of(topicPartition));
    verify(acknowledgment, never()).acknowledge();
    verifyNoInteractions(handler);
    assertThat(quarantines.evidence)
        .singleElement()
        .satisfies(evidence -> assertThat(evidence.record().eventId()).isEqualTo(EVENT_ID_HEX));
  }

  @Test
  void laterRecordInSamePollCannotReplaceEarlierFailedOffsetSeek() throws IOException {
    final AtomicInteger handlerCalls = new AtomicInteger();
    final MatchingEventPersistenceHandler handler = (envelope, partition, offset) -> {
      if (handlerCalls.incrementAndGet() == 1) {
        throw new IllegalStateException("temporary database failure");
      }
      return offset == 42L
          ? MatchingEventPersistenceOutcome.APPLIED
          : MatchingEventPersistenceOutcome.DUPLICATE;
    };
    final CriticalDeliveryController controller = controller(new RecordingQuarantineStore(), 3);
    final var consumer = new PersistenceMatchingEventConsumer(
        handler, controller, new PersistenceMatchingEventStatus(),
        MatchingTopologyProfile.LOCAL_5_400, mock(KafkaMatchingReadCursor.class));
    final Consumer<?, ?> kafka = mockConsumer();
    final Acknowledgment ack = mock(Acknowledgment.class);
    final TopicPartition partition = new TopicPartition("matching.events", 0);
    final ConsumerRecord<byte[], byte[]> first = record(EVENT_ID);
    final ConsumerRecord<byte[], byte[]> next =
        new ConsumerRecord<>("matching.events", 0, 43L, EVENT_ID, nativeTradePayload());

    consumer.onRawMatchingEvent(first, ack, kafka);
    consumer.onRawMatchingEvent(next, ack, kafka);

    assertThat(handlerCalls).hasValue(1);
    verify(kafka, times(2)).seek(partition, 42L);
    verify(ack, never()).acknowledge();

    consumer.onRawMatchingEvent(first, ack, kafka);
    consumer.onRawMatchingEvent(next, ack, kafka);
    assertThat(handlerCalls).hasValue(3);
    verify(ack, times(2)).acknowledge();
  }

  private CriticalDeliveryController controller(
      RecordingQuarantineStore quarantines, int attempts) {
    return new CriticalDeliveryController(
        "persistence-matching-events",
        attempts,
        "Correct the durable Persistence state, then resume the same topic partition and offset.",
        CLOCK,
        quarantines);
  }

  private Consumer<?, ?> mockConsumer() {
    return mock(Consumer.class);
  }

  private ConsumerRecord<byte[], byte[]> record(byte[] key) throws IOException {
    return new ConsumerRecord<>("matching.events", 0, 42L, key, nativeTradePayload());
  }

  private byte[] nativeTradePayload() throws IOException {
    try (InputStream stream =
        getClass()
            .getResourceAsStream(
                "/native-routing-fixtures/cpp-matching-trade-executed-v1.hex")) {
      if (stream == null) {
        throw new IOException("Native TRADE_EXECUTED test fixture is missing");
      }
      final String encoded =
          new String(stream.readAllBytes(), StandardCharsets.US_ASCII).replaceAll("\\s", "");
      return HexFormat.of().parseHex(encoded);
    }
  }

  private static final class RecordingQuarantineStore implements QuarantineStore {
    private final List<QuarantineEvidence> evidence = new ArrayList<>();

    @Override
    public void save(QuarantineEvidence quarantine) {
      evidence.add(quarantine);
    }

    @Override
    public void markRecovered(DeliveryPosition position, long recoveredAtUnixMs) {
      // This test only verifies creation of evidence for the exact blocked record.
    }
  }
}
