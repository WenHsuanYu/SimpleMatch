package com.simplematch.persistence.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import com.simplematch.config.delivery.CriticalDeliveryController;
import com.simplematch.config.delivery.DeliveryPosition;
import com.simplematch.config.delivery.QuarantineEvidence;
import com.simplematch.config.delivery.QuarantineStore;
import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.persistence.matching.MatchingEventPersistenceApplicationService;
import com.simplematch.persistence.matching.MatchingEventPersistenceHandler;
import com.simplematch.persistence.matching.MatchingEventPersistenceOutcome;
import com.simplematch.persistence.store.JdbcMatchingEventStore;
import java.io.IOException;
import java.io.InputStream;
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
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.transaction.support.TransactionTemplate;

/** Verifies native final-event bytes reach Persistence's real application transaction. */
@EmbeddedKafka(partitions = 5, topics = "matching.events")
class PersistenceMatchingEventConsumerTest {
  private static final Clock CLOCK =
      Clock.fixed(Instant.parse("2026-08-11T00:00:00Z"), ZoneOffset.UTC);
  private static final String EVENT_ID_HEX =
      "436c95c15c97744324aaaf0cfd6cd27b371839e944df9ae40ebab37a207cbb6f";
  private static final byte[] EVENT_ID = HexFormat.of().parseHex(EVENT_ID_HEX);

  private DriverManagerDataSource dataSource;
  private JdbcTemplate jdbcTemplate;
  private TransactionTemplate transactions;

  private void usePostgres() {
    dataSource = PostgresTestDatabase.create("persistence");
    Flyway.configure()
        .dataSource(dataSource)
        .schemas("persistence")
        .defaultSchema("persistence")
        .locations("classpath:db/migration/persistence")
        .load()
        .migrate();
    jdbcTemplate = new JdbcTemplate(dataSource);
    transactions = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
  }

  @Test
  @Timeout(60)
  void nativeTradeRollbackAndReplayCommitOnlyAfterPostgres(EmbeddedKafkaBroker broker)
      throws Exception {
    usePostgres();
    final TopicPartition partition = new TopicPartition("matching.events", 0);
    final String group = "persistence-test-" + UUID.randomUUID();
    final var service =
        new MatchingEventPersistenceApplicationService(new JdbcMatchingEventStore(jdbcTemplate), CLOCK);
    try (var producer = new KafkaProducer<>(
        Map.of("bootstrap.servers", broker.getBrokersAsString()),
        new ByteArraySerializer(), new ByteArraySerializer())) {
      assertThat(producer.send(new ProducerRecord<>(
          partition.topic(), partition.partition(), EVENT_ID, nativeTradePayload()))
          .get(10, TimeUnit.SECONDS).offset()).isZero();
      try (var consumer = brokerConsumer(broker, group)) {
        consumer.assign(List.of(partition));
        final var first = nextRecord(consumer, partition);
        final var failing = new PersistenceMatchingEventConsumer(
            (envelope, sourcePartition, offset) -> transactions.execute(status -> {
              service.persist(envelope, sourcePartition, offset);
              throw new IllegalStateException("Injected failure before PostgreSQL commit");
            }),
            controller(new RecordingQuarantineStore(), 2),
            new PersistenceMatchingEventStatus(), MatchingTopologyProfile.LOCAL_5_400);
        failing.onMatchingEvent(first,
            () -> consumer.commitSync(Map.of(partition, new OffsetAndMetadata(1))), consumer);
        assertThat(consumer.committed(Set.of(partition)).get(partition)).isNull();
        assertThat(count("matching_event_inbox")).isZero();
        assertThat(count("trades")).isZero();
        assertThat(count("order_fills")).isZero();
        assertThat(count("matching_consumer_progress")).isZero();
      }

      // A new consumer in the same group must replay the uncommitted physical offset.
      try (var consumer = brokerConsumer(broker, group)) {
        consumer.assign(List.of(partition));
        final var replay = nextRecord(consumer, partition);
        assertThat(replay.offset()).isZero();
        final var matchingConsumer = new PersistenceMatchingEventConsumer(
            realHandler(), controller(new RecordingQuarantineStore(), 2),
            new PersistenceMatchingEventStatus(), MatchingTopologyProfile.LOCAL_5_400);
        matchingConsumer.onMatchingEvent(replay, () -> {
          // The acknowledgment adapter observes PostgreSQL through an independent connection.
          assertCommittedTrade(0);
          assertThat(consumer.committed(Set.of(partition)).get(partition)).isNull();
          consumer.commitSync(Map.of(partition, new OffsetAndMetadata(1)));
        }, consumer);
        assertThat(consumer.committed(Set.of(partition)).get(partition).offset()).isEqualTo(1);
        assertThat(producer.send(new ProducerRecord<>(
            partition.topic(), partition.partition(), EVENT_ID, nativeTradePayload()))
            .get(10, TimeUnit.SECONDS).offset()).isEqualTo(1);
        final var duplicate = nextRecord(consumer, partition);
        matchingConsumer.onMatchingEvent(duplicate, () -> {
          assertCommittedTrade(1);
          consumer.commitSync(Map.of(partition, new OffsetAndMetadata(2)));
        }, consumer);
        assertThat(consumer.committed(Set.of(partition)).get(partition).offset()).isEqualTo(2);
      }
    }
  }

  private KafkaConsumer<byte[], byte[]> brokerConsumer(EmbeddedKafkaBroker broker, String group) {
    return new KafkaConsumer<>(Map.of(
        "bootstrap.servers", broker.getBrokersAsString(),
        "group.id", group, "enable.auto.commit", false,
        "auto.offset.reset", "earliest", "max.poll.records", 1),
        new ByteArrayDeserializer(), new ByteArrayDeserializer());
  }

  private ConsumerRecord<byte[], byte[]> nextRecord(
      KafkaConsumer<byte[], byte[]> consumer, TopicPartition partition) {
    final long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    while (System.nanoTime() < deadline) {
      final var records = consumer.poll(Duration.ofMillis(100)).records(partition);
      if (!records.isEmpty()) {
        return records.getFirst();
      }
    }
    throw new AssertionError("Expected a Kafka record from " + partition);
  }

  private void assertCommittedTrade(long offset) {
    // JdbcTemplate backed by a separate DataSource cannot participate in the writer transaction.
    final var observer = new JdbcTemplate(new DriverManagerDataSource(
        dataSource.getUrl(), dataSource.getUsername(), dataSource.getPassword()));
    assertThat(observer.queryForObject(
        "SELECT COUNT(*) FROM persistence.matching_event_inbox", Integer.class)).isEqualTo(1);
    assertThat(observer.queryForObject(
        "SELECT COUNT(*) FROM persistence.trades", Integer.class)).isEqualTo(1);
    assertThat(observer.queryForObject(
        "SELECT COUNT(*) FROM persistence.order_fills", Integer.class)).isEqualTo(2);
    assertThat(observer.queryForObject(
        "SELECT last_processed_offset FROM persistence.matching_consumer_progress", Long.class))
        .isEqualTo(offset);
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
            handler, controller, status, MatchingTopologyProfile.STANDARD_15_150);
    final TopicPartition topicPartition = new TopicPartition("matching.events", 0);

    matchingConsumer.onMatchingEvent(record(EVENT_ID), acknowledgment, kafkaConsumer);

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
            MatchingTopologyProfile.STANDARD_15_150);
    final ConsumerRecord<byte[], byte[]> record = record(new byte[32]);
    final TopicPartition topicPartition = new TopicPartition("matching.events", 0);

    matchingConsumer.onMatchingEvent(record, acknowledgment, kafkaConsumer);
    matchingConsumer.onMatchingEvent(record, acknowledgment, kafkaConsumer);

    verify(kafkaConsumer).seek(topicPartition, 42L);
    verify(kafkaConsumer).pause(List.of(topicPartition));
    verify(acknowledgment, never()).acknowledge();
    verifyNoInteractions(handler);
    assertThat(quarantines.evidence)
        .singleElement()
        .satisfies(evidence -> assertThat(evidence.record().eventId()).isEqualTo(EVENT_ID_HEX));
  }

  private MatchingEventPersistenceHandler realHandler() {
    final MatchingEventPersistenceApplicationService service =
        new MatchingEventPersistenceApplicationService(new JdbcMatchingEventStore(jdbcTemplate), CLOCK);
    return (envelope, partition, offset) ->
        transactions.execute(status -> service.persist(envelope, partition, offset));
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

  private int count(String table) {
    return jdbcTemplate.queryForObject(
        "SELECT COUNT(*) FROM persistence." + table, Integer.class);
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
