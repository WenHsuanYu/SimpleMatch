package com.simplematch.tradeledger.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import com.simplematch.config.delivery.CriticalConsumerOperationalStatusProvider;
import com.simplematch.config.delivery.DeliveryPosition;
import com.simplematch.config.delivery.KafkaMatchingReadCursor;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventFixtures;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventKey;
import com.simplematch.proto.v1.matching.MatchingEvent;
import com.simplematch.tools.postgresql.PostgresPrincipals.Principal;
import com.simplematch.tradeledger.config.TradeLedgerMatchingEventConsumerConfiguration;
import com.simplematch.tradeledger.matching.MatchingEventPersistenceService;
import com.simplematch.tradeledger.store.JdbcMatchingEventStore;
import com.simplematch.tradeledger.support.TradeLedgerTestDatabase;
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
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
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
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionExecution;
import org.springframework.transaction.TransactionExecutionListener;
import org.springframework.transaction.annotation.EnableTransactionManagement;

/** Verifies native final-event bytes reach Trade Ledger's real application transaction. */
@EmbeddedKafka(partitions = 5, topics = "matching.events")
class KafkaMatchingEventConsumerTest {
  private static final Clock CLOCK =
      Clock.fixed(Instant.parse("2026-08-11T00:00:00Z"), ZoneOffset.UTC);
  private static final String EVENT_ID_HEX =
      "0198a00100007000800000000000000200000000";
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
    final String group = "trade-ledger-transactional-" + UUID.randomUUID();
    try (var database = new TradeLedgerTestDatabase();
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
          .withPropertyValues("simplematch.trade-ledger.matching-events.topic=" + topic,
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
            final var health = context.getBean(MatchingEventsHealthIndicator.class);
            final var status = context.getBean(MatchingEventStatus.class);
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
                .getListenerContainer(KafkaMatchingEventConsumer.MATCHING_LISTENER_ID);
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
    final String group = "trade-ledger-test-" + UUID.randomUUID();
    try (var database = new TradeLedgerTestDatabase();
        var producer = new KafkaProducer<>(
            Map.of("bootstrap.servers", broker.getBrokersAsString()),
            new ByteArraySerializer(), new ByteArraySerializer());
        var inspector = brokerConsumer(broker, group)) {
      database.install();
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
      final var position = new DeliveryPosition(partition.topic(), partition.partition(), 0);
      listenerContext(broker, group, runtime, transactionManager)
          .run(context -> {
            assertThat(context).hasNotFailed();
            final var status = context.getBean(MatchingEventStatus.class);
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
            assertFactCounts(observer, new FactCounts(0, 0, 0, 0, 5));
          });

      // The entire first application context is closed before owner-authorized repair.
      final String sourceTopicId;
      try (var admin = Admin.create(Map.of("bootstrap.servers", broker.getBrokersAsString()))) {
        sourceTopicId = admin.describeTopics(Set.of(partition.topic())).allTopicNames()
            .get(10, TimeUnit.SECONDS).get(partition.topic()).topicId().toString();
      }
      final String checkpoint =
          """
          SELECT last_processed_offset, source_topic_id
          FROM persistence.matching_consumer_progress WHERE partition_id=0
          """;
      final var before = observer.queryForMap(checkpoint);
      assertThat(before).containsEntry("last_processed_offset", -1L)
          .containsEntry("source_topic_id", sourceTopicId);
      final String evidenceQuery =
          """
          SELECT encode(event_id, 'hex'), encode(payload_sha256, 'hex') AS payload_hash,
              reason, quarantined_at_unix_ms
          FROM persistence.matching_consumer_quarantines
          WHERE consumer_name='persistence-matching-events' AND partition_id=0 AND offset_value=0
          """;
      final var evidence = observer.queryForMap(evidenceQuery);
      migrator.execute(
          """
          ALTER TABLE persistence.matching_consumer_progress
          DROP CONSTRAINT fixture_reject_progress
          """);
      final var repair = new JdbcMatchingEventQuarantineStore(migrator);
      assertThatThrownBy(() -> repair.markRecovered("different-consumer", position, CLOCK.millis()))
          .isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(() -> repair.markRecovered("persistence-matching-events",
          new DeliveryPosition(partition.topic(), 0, 1), CLOCK.millis()))
          .isInstanceOf(IllegalStateException.class);
      repair.markRecovered("persistence-matching-events", position, CLOCK.millis());
      assertThat(repair.loadOpenPositions("persistence-matching-events")).isEmpty();
      assertThat(observer.queryForMap(checkpoint)).isEqualTo(before);
      assertThat(observer.queryForMap(evidenceQuery)).isEqualTo(evidence);

      // Observe the business transaction, not the source-pin transaction on assignment.
      // Physical commit precedes the listener's actual Kafka acknowledgment.
      final var gates = List.of(new TransactionGate(), new TransactionGate());
      final var rolledBack = new TransactionGate();
      final var successfulCommits = new AtomicInteger();
      final var transientRollbacks = new AtomicInteger();
      final var replayManager = new DataSourceTransactionManager(runtime);
      replayManager.setTransactionExecutionListeners(List.of(new TransactionExecutionListener() {
        @Override
        public void afterCommit(TransactionExecution transaction, Throwable failure) {
          if (failure == null
              && (MatchingEventPersistenceService.class.getName() + ".persistVerified")
                  .equals(transaction.getTransactionName())) {
            final int index = successfulCommits.getAndIncrement();
            if (index < gates.size()) {
              gates.get(index).observe();
            }
          }
        }

        @Override
        public void afterRollback(TransactionExecution transaction, Throwable failure) {
          if (failure == null && successfulCommits.get() == 1
              && (MatchingEventPersistenceService.class.getName() + ".persistVerified")
                  .equals(transaction.getTransactionName())) {
            transientRollbacks.incrementAndGet();
            rolledBack.observe();
          }
        }
      }));
      listenerContext(broker, group, runtime, replayManager)
          .withPropertyValues("simplematch.trade-ledger.matching-events.maximum-attempts=2")
          .run(context -> {
            try {
              assertThat(context).hasNotFailed();
              gates.getFirst().awaitCompletion();
              assertCommittedTrade(observer, 0);
              assertThat(
                      inspector.committed(Set.of(partition), Duration.ofSeconds(2)).get(partition))
                  .isNull();
              gates.getFirst().release();
              await(() -> committedOffset(inspector, partition) == 1L);
              migrator.execute(
                  """
                  ALTER TABLE persistence.matching_consumer_progress
                  ADD CONSTRAINT fixture_retry_progress CHECK (last_processed_offset <> 1)
                  """);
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
              rolledBack.awaitCompletion();
              assertCommittedTrade(observer, 0);
              assertThat(committedOffset(inspector, partition)).isEqualTo(1);
              migrator.execute(
                  """
                  ALTER TABLE persistence.matching_consumer_progress
                  DROP CONSTRAINT fixture_retry_progress
                  """);
              rolledBack.release();
              gates.getLast().awaitCompletion();
              assertCommittedTrade(observer, 1);
              assertThat(committedOffset(inspector, partition)).isEqualTo(1);
              gates.getLast().release();
              await(() -> committedOffset(inspector, partition) == 2L);
              assertThat(transientRollbacks).hasValue(1);
              assertThat(repair.loadOpenPositions("persistence-matching-events")).isEmpty();
            } finally {
              rolledBack.release();
              gates.forEach(TransactionGate::release);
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
            final var status = context.getBean(MatchingEventStatus.class);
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
                "trade-ledger-config", new ClassPathResource("application.yaml"))) {
              context.getEnvironment().getPropertySources().addLast(source);
            }
          } catch (IOException failure) {
            throw new UncheckedIOException(failure);
          }
        })
        .withConfiguration(AutoConfigurations.of(KafkaAutoConfiguration.class))
        .withUserConfiguration(TradeLedgerMatchingEventConsumerConfiguration.class,
            TransactionConfiguration.class, MatchingEventPersistenceService.class,
            JdbcMatchingEventStore.class)
        .withPropertyValues(
            "spring.kafka.bootstrap-servers=" + broker.getBrokersAsString(),
            "spring.kafka.consumer.group-id=" + group,
            "simplematch.trade-ledger.matching-events.enabled=true",
            "simplematch.trade-ledger.matching-events.maximum-attempts=1",
            "simplematch.matching.topology-profile=FIVE_PARTITIONS")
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
        "auto.offset.reset", "earliest", "isolation.level", "read_committed"),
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

  private static final class TransactionGate {
    private final CountDownLatch completed = new CountDownLatch(1);
    private final CountDownLatch released = new CountDownLatch(1);

    void observe() {
      completed.countDown();
      try {
        if (!released.await(20, TimeUnit.SECONDS)) {
          throw new IllegalStateException("Transaction observation was not released");
        }
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException("Interrupted transaction observation", interrupted);
      }
    }

    void awaitCompletion() throws InterruptedException {
      assertThat(completed.await(15, TimeUnit.SECONDS)).isTrue();
    }

    void release() {
      released.countDown();
    }
  }

  private static void assertCommittedTrade(JdbcTemplate observer, long offset) {
    assertFactCounts(observer, new FactCounts(1, 1, 2, 2, 5));
    assertThat(observer.queryForObject(
        "SELECT last_processed_offset FROM persistence.matching_consumer_progress "
            + "WHERE partition_id=0", Long.class))
        .isEqualTo(offset);
  }

  private static void assertFactCounts(JdbcTemplate observer, FactCounts expected) {
    assertThat(observer.queryForObject(
        "SELECT COUNT(*) FROM persistence.matching_event_inbox", Integer.class))
        .isEqualTo(expected.inbox());
    assertThat(observer.queryForObject(
        "SELECT COUNT(*) FROM persistence.trades", Integer.class))
        .isEqualTo(expected.trades());
    assertThat(observer.queryForObject(
        "SELECT COUNT(*) FROM persistence.order_fills", Integer.class))
        .isEqualTo(expected.fills());
    assertThat(observer.queryForObject(
        "SELECT COUNT(*) FROM persistence.matching_order_projections", Integer.class))
        .isEqualTo(expected.projections());
    assertThat(observer.queryForObject(
        "SELECT COUNT(*) FROM persistence.matching_consumer_progress", Integer.class))
        .isEqualTo(expected.progress());
  }

  private record FactCounts(int inbox, int trades, int fills, int projections, int progress) {}

  @Test
  @Timeout(120)
  void malformedKeyQuarantinesOnlyItsPartitionAndSurvivesRestart(EmbeddedKafkaBroker broker)
      throws Exception {
    final String topic = "matching.events.quarantine-persistence";
    broker.addTopics(topic);
    final var blocked = new TopicPartition(topic, 0);
    final var healthy = new TopicPartition(topic, 1);
    final String group = "trade-ledger-quarantine-" + UUID.randomUUID();
    try (var database = new TradeLedgerTestDatabase();
        var producer = new KafkaProducer<>(Map.of("bootstrap.servers", broker.getBrokersAsString()),
            new ByteArraySerializer(), new ByteArraySerializer());
        var inspector = brokerConsumer(broker, group)) {
      database.install();
      final var runtime = database.source(Principal.PERSISTENCE_RUNTIME);
      final var observer = new JdbcTemplate(runtime);
      final var original = MatchingEvent.parseFrom(nativeTradePayload());
      final var command = UUID.fromString(original.getSourceCommandId());
      final var healthyEvent = original.toBuilder().setPartitionId(1)
          .setEventId(ByteString.copyFrom(MatchingEventKey.encode(
              command, original.getOutputIndex())))
          .build();
      producer.send(new ProducerRecord<>(topic, 0, new byte[32], nativeTradePayload()))
          .get(10, TimeUnit.SECONDS);
      producer.send(new ProducerRecord<>(topic, 0, EVENT_ID, nativeTradePayload()))
          .get(10, TimeUnit.SECONDS);

      final var runner = listenerContext(broker, group, runtime,
          new DataSourceTransactionManager(runtime))
          .withPropertyValues("simplematch.trade-ledger.matching-events.topic=" + topic,
              "simplematch.trade-ledger.matching-events.maximum-attempts=2");
      for (int run = 0; run < 2; run++) {
        final boolean firstRun = run == 0;
        runner.run(context -> {
          assertThat(context).hasNotFailed();
          final var status = context.getBean(MatchingEventStatus.class);
          final var provider = context.getBean(CriticalConsumerOperationalStatusProvider.class);
          await(() -> status.quarantinePosition()
              .filter(new DeliveryPosition(topic, 0, 0)::equals).isPresent());
          assertThat(observer.queryForObject(
              """
              SELECT reason FROM persistence.matching_consumer_quarantines
              WHERE partition_id=0 AND offset_value=0 AND status='QUARANTINED'
              """, String.class)).contains("Kafka key must equal eventId bytes");
          if (firstRun) {
            assertFactCounts(observer, new FactCounts(0, 0, 0, 0, 5));
            producer.send(new ProducerRecord<>(topic, 1, healthyEvent.getEventId().toByteArray(),
                healthyEvent.toByteArray())).get(10, TimeUnit.SECONDS);
          }
          await(() -> committedOffset(inspector, healthy) == 1L);
          await(() -> provider.current(status::oldestUnprocessedAgeMillis).committedOffsets()
              .equals(Map.of(0, 0L, 1, 1L, 2, 0L, 3, 0L, 4, 0L)));
          assertThat(committedOffset(inspector, blocked)).isEqualTo(-1L);
          assertFactCounts(observer, new FactCounts(1, 1, 2, 2, 5));
          assertThat(observer.queryForObject(
              "SELECT event_id FROM persistence.matching_event_inbox", byte[].class))
              .isEqualTo(healthyEvent.getEventId().toByteArray());
          assertThat(observer.queryForObject(
              "SELECT event_id FROM persistence.matching_consumer_quarantines", byte[].class))
              .isEqualTo(EVENT_ID);
          assertThat(context.getBean(MatchingEventsHealthIndicator.class)
              .health().getDetails()).containsEntry("state", "QUARANTINED");
        });
      }
    }
  }

  @Test
  @Timeout(120)
  void unavailableQuarantinePersistenceStopsTheNativeListener(EmbeddedKafkaBroker broker)
      throws Exception {
    final String topic = "matching.events.quarantine-save-failure";
    broker.addTopics(topic);
    final var partition = new TopicPartition(topic, 0);
    final String group = "trade-ledger-save-failure-" + UUID.randomUUID();
    try (var database = new TradeLedgerTestDatabase();
        var producer = new KafkaProducer<>(Map.of("bootstrap.servers", broker.getBrokersAsString()),
            new ByteArraySerializer(), new ByteArraySerializer());
        var inspector = brokerConsumer(broker, group)) {
      database.install();
      final var runtime = database.source(Principal.PERSISTENCE_RUNTIME);
      final var observer = new JdbcTemplate(runtime);
      final var migrator = new JdbcTemplate(database.source(Principal.PERSISTENCE_MIGRATOR));
      producer.send(new ProducerRecord<>(topic, 0, EVENT_ID, nativeTradePayload()))
          .get(10, TimeUnit.SECONDS);
      listenerContext(broker, group, runtime, new DataSourceTransactionManager(runtime))
          .withPropertyValues("simplematch.trade-ledger.matching-events.topic=" + topic)
          .run(context -> {
            assertThat(context).hasNotFailed();
            final var cursor = context.getBean(KafkaMatchingReadCursor.class);
            final var container = context.getBean(KafkaListenerEndpointRegistry.class)
                .getListenerContainer(KafkaMatchingEventConsumer.MATCHING_LISTENER_ID);
            await(() -> committedOffset(inspector, partition) == 1L);
            assertThat(container.isRunning()).isTrue();
            assertThat(cursor.verifiedProgress()).isPresent();
            migrator.execute(
                """
                ALTER TABLE persistence.matching_consumer_quarantines
                ADD CONSTRAINT fixture_reject_quarantine CHECK (FALSE)
                """);
            producer.send(new ProducerRecord<>(topic, 0, new byte[32], nativeTradePayload()))
                .get(10, TimeUnit.SECONDS);
            producer.send(new ProducerRecord<>(topic, 0, EVENT_ID, nativeTradePayload()))
                .get(10, TimeUnit.SECONDS);
            await(() -> !container.isRunning() && cursor.verifiedProgress().isEmpty());
            final var status = context.getBean(MatchingEventStatus.class);
            assertThat(status.oldestUnprocessedAgeMillis(Map.of(0, 1L))).containsKey(0);
            assertThat(status.quarantinePosition()).isEmpty();
            assertThat(committedOffset(inspector, partition)).isEqualTo(1);
            assertCommittedTrade(observer, 0);
            assertThat(observer.queryForObject(
                "SELECT COUNT(*) FROM persistence.matching_consumer_quarantines", Integer.class))
                .isZero();
            assertThat(context.getBean(MatchingEventsHealthIndicator.class)
                .health().getDetails()).containsEntry("state", "SOURCE_UNVERIFIED");
          });
    }
  }

  @Test
  @Timeout(120)
  void uncertainAcknowledgmentRequiresSourceReverificationWithoutQuarantine(
      EmbeddedKafkaBroker broker) throws Exception {
    final String topic = "matching.events.ack-persistence";
    broker.addTopics(topic);
    final var partition = new TopicPartition(topic, 0);
    final String group = "trade-ledger-ack-" + UUID.randomUUID();
    try (var database = new TradeLedgerTestDatabase();
        var producer = new KafkaProducer<>(Map.of("bootstrap.servers", broker.getBrokersAsString()),
            new ByteArraySerializer(), new ByteArraySerializer());
        var consumer = brokerConsumer(broker, group)) {
      database.install();
      final var runtime = database.source(Principal.PERSISTENCE_RUNTIME);
      final var observer = new JdbcTemplate(runtime);
      producer.send(new ProducerRecord<>(topic, 0, EVENT_ID, nativeTradePayload()))
          .get(10, TimeUnit.SECONDS);
      listenerContext(broker, group, runtime, new DataSourceTransactionManager(runtime))
          .withPropertyValues("simplematch.trade-ledger.matching-events.topic=" + topic,
              "simplematch.trade-ledger.matching-events.enabled=false")
          .run(context -> {
            assertThat(context).hasNotFailed();
            final var cursor = context.getBean(KafkaMatchingReadCursor.class);
            final var listener = context.getBean(KafkaMatchingEventConsumer.class);
            final var assigned = List.of(partition, new TopicPartition(topic, 1),
                new TopicPartition(topic, 2), new TopicPartition(topic, 3),
                new TopicPartition(topic, 4));
            consumer.assign(assigned);
            cursor.onPartitionsAssigned(consumer, assigned);
            final var first = pollRecord(consumer, partition);
            assertThatThrownBy(() -> listener.onMatchingEvent(first, () -> {
              throw new IllegalStateException("fixture uncertain ACK");
            }, consumer)).hasMessage("fixture uncertain ACK");
            assertCommittedTrade(observer, 0);
            assertThat(committedOffset(consumer, partition)).isEqualTo(-1L);
            assertThat(cursor.verifiedProgress()).isEmpty();
            assertThatThrownBy(() -> cursor.positionFor(consumer, first))
                .hasMessageContaining("lacks verified ordered read authority");
            assertThat(observer.queryForObject(
                "SELECT COUNT(*) FROM persistence.matching_consumer_quarantines", Integer.class))
                .isZero();

            producer.send(new ProducerRecord<>(topic, 0, EVENT_ID, nativeTradePayload()))
                .get(10, TimeUnit.SECONDS);
            cursor.onPartitionsAssigned(consumer, assigned);
            assertThat(consumer.position(partition)).isEqualTo(1L);
            final var second = pollRecord(consumer, partition);
            assertThat(second.offset()).isEqualTo(1L);
            listener.onMatchingEvent(second,
                () -> consumer.commitSync(Map.of(partition, new OffsetAndMetadata(2L))), consumer);
            assertThat(committedOffset(consumer, partition)).isEqualTo(2L);
            assertCommittedTrade(observer, 1);
            assertThat(cursor.verifiedProgress().orElseThrow().durableNextOffsets())
                .containsEntry(0, 2L);
          });
    }
  }

  private ConsumerRecord<byte[], byte[]> pollRecord(
      KafkaConsumer<byte[], byte[]> consumer, TopicPartition partition) {
    final long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    while (System.nanoTime() < deadline) {
      final var records = consumer.poll(Duration.ofMillis(100)).records(partition);
      if (!records.isEmpty()) {
        return records.getFirst();
      }
    }
    throw new AssertionError("No committed Matching Event received");
  }

  private byte[] nativeTradePayload() {
    return MatchingEventFixtures.tradeExecuted().toByteArray();
  }
}
