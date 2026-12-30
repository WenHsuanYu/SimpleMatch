package com.simplematch.tradeledger.matching;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import com.simplematch.config.delivery.KafkaMatchingReadCursor;
import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventKey;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.proto.v1.ArtifactIdentity;
import com.simplematch.proto.v1.Side;
import com.simplematch.proto.v1.VenueInstrument;
import com.simplematch.proto.v1.matching.MatchingEvent;
import com.simplematch.proto.v1.matching.MatchingEventType;
import com.simplematch.proto.v1.matching.TradeExecuted;
import com.simplematch.proto.v1.matching.TradeLeg;
import com.simplematch.proto.v1.matching.TradeLegState;
import com.simplematch.tradeledger.store.JdbcMatchingEventStore;
import java.sql.Connection;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.jdbc.JdbcTestUtils;
import org.springframework.transaction.support.TransactionTemplate;

/** Verifies the Trade Ledger application owns one atomic final-event database outcome. */
@EmbeddedKafka(partitions = 5, topics = "matching.events.concurrent-persistence")
class MatchingEventPersistenceServiceTest {
  private static final String TOPIC = "matching.events.concurrent-persistence";
  private static final Clock CLOCK =
      Clock.fixed(Instant.parse("2026-08-11T00:00:00Z"), ZoneOffset.UTC);
  private static final ArtifactIdentity ARTIFACT =
      ArtifactIdentity.newBuilder()
          .setTradingDay("2026-08-11")
          .setContentSha256("559b20a59b27576d983eb1b45737f9714c9a3b21f44c2bfb119cf0190f12a2e2")
          .build();
  private static final String TRADING_SESSION_ID = "2026-08-11-regular";
  private static final int PARTITION_ID = 0;
  private static final UUID SOURCE_COMMAND_ID =
      UUID.fromString("0198a001-0000-7000-8000-000000000001");
  private static final int OUTPUT_INDEX = 0;

  private DriverManagerDataSource dataSource;
  private JdbcTemplate jdbcTemplate;
  private MatchingEventPersistenceHandler handler;
  private JdbcMatchingEventStore store;
  private TransactionTemplate transactions;

  @BeforeEach
  void setUp() {
    dataSource = PostgresTestDatabase.create("trade-ledger");
    Flyway.configure()
        .dataSource(dataSource)
        .schemas("persistence")
        .defaultSchema("persistence")
        .locations("classpath:db/migration/trade-ledger")
        .load()
        .migrate();
    jdbcTemplate = new JdbcTemplate(dataSource);
    final var transactionManager = new DataSourceTransactionManager(dataSource);
    store = new JdbcMatchingEventStore(
        jdbcTemplate, transactionManager, MatchingTopologyProfile.FIVE_PARTITIONS);
    handler = new MatchingEventPersistenceService(store, CLOCK);
    transactions = new TransactionTemplate(transactionManager);
  }

  @ParameterizedTest
  @CsvSource({"FIVE_PARTITIONS, FIFTEEN_PARTITIONS, 4, 5",
      "FIFTEEN_PARTITIONS, FIVE_PARTITIONS, 14, 15"})
  void disjointAssignmentsCannotChangeKafkaSource(
      MatchingTopologyProfile selected, MatchingTopologyProfile mismatched,
      int lastPartition, int expectedCount) {
    final var transactionManager = new DataSourceTransactionManager(dataSource);
    final var selectedStore = new JdbcMatchingEventStore(
        jdbcTemplate, transactionManager, selected);
    assertThat(selectedStore.pinAndLoadPartitions("original-topic", Set.of(lastPartition)))
        .isEqualTo(Map.of(lastPartition, 0L));

    assertThatThrownBy(() -> selectedStore.pinAndLoadPartitions("replacement-topic", Set.of(0)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("topic instance changed");
    assertThatThrownBy(() -> selectedStore.pinAndLoadPartitions("original-topic", Set.of(expectedCount)))
        .isInstanceOf(IllegalStateException.class);
    final var mismatchedStore = new JdbcMatchingEventStore(
        jdbcTemplate, transactionManager, mismatched);
    assertThatThrownBy(() -> mismatchedStore.pinAndLoadPartitions("original-topic", Set.of(0)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("topology changed");
    assertThat(count("matching_consumer_progress")).isEqualTo(expectedCount);
    assertThat(new JdbcMatchingEventStore(jdbcTemplate, transactionManager, selected)
        .pinAndLoadPartitions("original-topic", Set.of(0, lastPartition)))
        .isEqualTo(Map.of(0, 0L, lastPartition, 0L));
    assertThat(selectedStore.loadLastProcessedOffsets()).isEmpty();
  }

  @Test
  void unpinnedHistoryRollsBackAllNewTopicPins() {
    jdbcTemplate.update(
        """
        INSERT INTO persistence.matching_consumer_progress
          (consumer_name, partition_id, last_processed_offset, updated_at_unix_ms)
        VALUES ('persistence-matching-events', 1, 0, 0)
        """);
    assertThatThrownBy(() -> store.pinAndLoadPartitions("original-topic", Set.of(0)))
        .isInstanceOf(IllegalStateException.class);
    assertThat(count("matching_consumer_progress")).isOne();
    assertThat(store.loadLastProcessedOffsets()).isEqualTo(Map.of(1, 0L));
  }

  @Test
  @Timeout(value = 1, unit = TimeUnit.MINUTES)
  void simultaneousSameEventClaimsCommitOnlyOneSetOfFacts(EmbeddedKafkaBroker broker)
      throws Exception {
    final var envelope = tradeEnvelope();
    final var properties = Map.<String, Object>of("bootstrap.servers", broker.getBrokersAsString());
    final var partition = new TopicPartition(TOPIC, 0);
    try (var producer = new KafkaProducer<>(properties,
             new ByteArraySerializer(), new ByteArraySerializer());
         var consumer = new KafkaConsumer<>(Map.of(
             "bootstrap.servers", broker.getBrokersAsString(),
             "group.id", "concurrent-persistence-" + UUID.randomUUID(),
             "enable.auto.commit", false, "isolation.level", "read_committed",
             "auto.offset.reset", "none"),
             new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
      producer.send(new ProducerRecord<>(TOPIC, 0, envelope.eventIdBytes(), envelope.rawValue()))
          .get(10, TimeUnit.SECONDS);
      consumer.assign(List.of(partition));
      final var cursor =
          new KafkaMatchingReadCursor(
              properties,
              new KafkaMatchingReadCursor.SourceTopic(TOPIC, 5),
              store::pinAndLoadPartitions);
      cursor.onPartitionsAssigned(consumer, List.of(partition));
      final var record = pollRecord(consumer, partition);
      final var position = cursor.positionFor(consumer, record);
      final var observed = FinalMatchingEventEnvelope.parse(record.value());
      claimConcurrently(observed, position);
      consumer.commitSync(Map.of(partition, new OffsetAndMetadata(1L)));
      cursor.acknowledged(position);

      producer.send(new ProducerRecord<>(TOPIC, 0, envelope.eventIdBytes(), envelope.rawValue()))
          .get(10, TimeUnit.SECONDS);
      final var nextRecord = pollRecord(consumer, partition);
      final var next = cursor.positionFor(consumer, nextRecord);
      final var nextEnvelope = FinalMatchingEventEnvelope.parse(nextRecord.value());
      final var outcome = transactions.execute(
          ignored -> handler.persistVerified(nextEnvelope, next));
      assertThat(outcome).isEqualTo(MatchingEventPersistenceOutcome.DUPLICATE);
      consumer.commitSync(Map.of(partition, new OffsetAndMetadata(2L)));
      cursor.acknowledged(next);
      assertThatThrownBy(() -> transactions.execute(
          ignored -> handler.persistVerified(observed, position)))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("checkpoint changed");
    }
    assertThat(count("matching_event_inbox")).isOne();
    assertThat(count("trades")).isOne();
    assertThat(jdbcTemplate.queryForObject(
        "SELECT executed_at_unix_ms FROM persistence.trades", Long.class))
        .isEqualTo(1_786_410_000_789L);
    assertThat(count("order_fills")).isEqualTo(2);
    assertThat(count("matching_order_projections")).isEqualTo(2);
    assertThat(count("matching_consumer_progress")).isEqualTo(5);
    assertThat(store.loadLastProcessedOffsets()).isEqualTo(Map.of(0, 1L));
  }

  private void claimConcurrently(FinalMatchingEventEnvelope envelope,
      KafkaMatchingReadCursor.ReadPosition position) throws Exception {
    try (Connection gate = dataSource.getConnection()) {
      gate.setAutoCommit(false);
      new JdbcTemplate(new SingleConnectionDataSource(gate, true))
          .execute("LOCK TABLE persistence.matching_event_inbox IN SHARE MODE");
      try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
        final var first = workers.submit(
            () -> transactions.execute(ignored -> handler.persistVerified(envelope, position)));
        final var second = workers.submit(
            () -> transactions.execute(ignored -> handler.persistVerified(envelope, position)));
        try {
          awaitBothInsertsBlocked();
        } finally {
          gate.rollback();
        }
        assertThat(List.of(first.get(20, TimeUnit.SECONDS), second.get(20, TimeUnit.SECONDS)))
            .containsExactlyInAnyOrder(
                MatchingEventPersistenceOutcome.APPLIED, MatchingEventPersistenceOutcome.DUPLICATE);
      }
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

  private void awaitBothInsertsBlocked() throws InterruptedException {
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (System.nanoTime() < deadline) {
      final Integer blocked = jdbcTemplate.queryForObject(
          "SELECT count(*) FROM pg_locks WHERE NOT granted AND locktype = 'relation' "
              + "AND relation = 'persistence.matching_event_inbox'::regclass",
          Integer.class);
      if (blocked != null && blocked >= 2) {
        return;
      }
      Thread.sleep(25);
    }
    throw new AssertionError("Both claims did not reach the PostgreSQL insert boundary");
  }

  private int count(String table) {
    return JdbcTestUtils.countRowsInTable(jdbcTemplate, "persistence." + table);
  }

  private FinalMatchingEventEnvelope tradeEnvelope() throws Exception {
    return FinalMatchingEventEnvelope.parse(
        MatchingEvent.newBuilder()
            .setSchemaVersion(1)
            .setEventId(
                ByteString.copyFrom(
                    MatchingEventKey.encode(SOURCE_COMMAND_ID, OUTPUT_INDEX)))
            .setTradingSessionId(TRADING_SESSION_ID)
            .setPartitionId(PARTITION_ID)
            .setSourceCommandId(SOURCE_COMMAND_ID.toString())
            .setSourceInputOffset(42L)
            .setOutputIndex(OUTPUT_INDEX)
            .setArtifactIdentity(ARTIFACT)
            .setRoutingAlgorithmVersion("stable-least-loaded-v1")
            .setEventType(MatchingEventType.MATCHING_EVENT_TYPE_TRADE_EXECUTED)
            .setTradeExecuted(
                TradeExecuted.newBuilder()
                    .setInstrument(
                        VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2330"))
                    .setMaker(
                        leg(
                            "0198a001-0000-7000-8000-000000000011",
                            "0198a001-0000-7000-8000-0000000000aa",
                            Side.SIDE_SELL))
                    .setTaker(
                        leg(
                            "0198a001-0000-7000-8000-000000000012",
                            "0198a001-0000-7000-8000-0000000000bb",
                            Side.SIDE_BUY))
                    .setAggressorSide(Side.SIDE_BUY)
                    .setQuantityShares(100L)
                    .setPriceUnits(1_000_000L)
                    .setExecutedAtUnixMs(1_786_410_000_789L))
            .build()
            .toByteArray());
  }

  private TradeLeg leg(String orderId, String accountId, Side side) {
    return TradeLeg.newBuilder()
        .setOrderId(orderId)
        .setAccountId(accountId)
        .setSide(side)
        .setCumulativeQuantityShares(100L)
        .setLeavesQuantityShares(0L)
        .setAveragePriceUnits(1_000_000L)
        .setResultingState(TradeLegState.TRADE_LEG_STATE_FILLED)
        .build();
  }
}
