package com.simplematch.persistence.matching;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.contracts.common.v2.Side;
import com.simplematch.contracts.common.v2.VenueInstrument;
import com.simplematch.contracts.matching.runtime.v1.ArtifactIdentity;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.MatchingEvent;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventIdentityV1;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventType;
import com.simplematch.contracts.matching.runtime.v1.TradeExecuted;
import com.simplematch.contracts.matching.runtime.v1.TradeLeg;
import com.simplematch.contracts.matching.runtime.v1.TradeLegState;
import com.simplematch.persistence.store.JdbcMatchingEventStore;
import java.sql.Connection;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;

/** Verifies the Persistence application Interface owns one atomic final-event database outcome. */
class MatchingEventPersistenceApplicationServiceTest {
  private static final Clock CLOCK =
      Clock.fixed(Instant.parse("2026-08-11T00:00:00Z"), ZoneOffset.UTC);
  private static final ArtifactIdentity ARTIFACT =
      ArtifactIdentity.newBuilder()
          .setTradingDay("2026-08-11")
          .setContentSha256("7cd06c51691bcde248e606ed1adfaddc4bd10ece582a6803fd2f04155a032943")
          .build();
  private static final String TRADING_SESSION_ID = "2026-08-11-regular";
  private static final int PARTITION_ID = 0;
  private static final UUID SOURCE_COMMAND_ID =
      UUID.fromString("0198a001-0000-7000-8000-000000000001");
  private static final int OUTPUT_INDEX = 0;
  private static final int MATCH_INDEX = 0;

  private DriverManagerDataSource dataSource;
  private JdbcTemplate jdbcTemplate;
  private MatchingEventPersistenceHandler handler;
  private TransactionTemplate transactions;

  @BeforeEach
  void setUp() {
    dataSource = PostgresTestDatabase.create("persistence");
    Flyway.configure()
        .dataSource(dataSource)
        .schemas("persistence")
        .defaultSchema("persistence")
        .locations("classpath:db/migration/persistence")
        .load()
        .migrate();
    jdbcTemplate = new JdbcTemplate(dataSource);
    handler =
        new MatchingEventPersistenceApplicationService(
            new JdbcMatchingEventStore(jdbcTemplate), CLOCK);
    transactions = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
  }

  @Test
  void missingInitialCheckpointRejectsUnanchoredFirstKafkaOffset() throws Exception {
    final FinalMatchingEventEnvelope envelope = tradeEnvelope();

    assertThatThrownBy(() -> transactions.execute(ignored -> handler.persist(envelope, 0, 42L)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("noncontiguous Kafka offset");
    assertThat(count("matching_event_inbox")).isZero();
    assertThat(count("trades")).isZero();
    assertThat(count("order_fills")).isZero();
    assertThat(count("matching_order_projections")).isZero();
    assertThat(count("matching_consumer_progress")).isZero();

    final MatchingEventPersistenceOutcome first =
        transactions.execute(ignored -> handler.persist(envelope, 0, 0L));
    assertThat(first).isEqualTo(MatchingEventPersistenceOutcome.APPLIED);
    assertThat(count("matching_consumer_progress")).isOne();
  }

  @Test
  void disjointAssignmentsCannotMixKafkaTopicInstances() {
    final var store = new JdbcMatchingEventStore(jdbcTemplate);
    assertThat(store.pinAndLoad("original-topic", Set.of(1))).isEqualTo(Map.of(1, 0L));

    assertThatThrownBy(() -> store.pinAndLoad("replacement-topic", Set.of(0)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("topic instance changed");
    assertThat(count("matching_consumer_progress")).isEqualTo(5);
    assertThat(store.pinAndLoad("original-topic", Set.of(0, 1)))
        .isEqualTo(Map.of(0, 0L, 1, 0L));
    assertThat(store.loadLastProcessedOffsets()).isEmpty();
  }

  @Test
  void unpinnedRawHistoryRollsBackAllNewTopicPins() {
    jdbcTemplate.update(
        """
        INSERT INTO persistence.matching_consumer_progress
          (consumer_name, partition_id, last_processed_offset, updated_at_unix_ms)
        VALUES ('persistence-matching-events', 1, 0, 0)
        """);
    final var store = new JdbcMatchingEventStore(jdbcTemplate);
    assertThatThrownBy(() -> store.pinAndLoad("original-topic", Set.of(0)))
        .isInstanceOf(IllegalStateException.class);
    assertThat(count("matching_consumer_progress")).isOne();
    assertThat(store.loadLastProcessedOffsets()).isEqualTo(Map.of(1, 0L));
  }

  @Test
  void rawDeliveryCannotAdvancePinnedCheckpoint() throws Exception {
    final var store = new JdbcMatchingEventStore(jdbcTemplate);
    final var envelope = tradeEnvelope();
    assertThat(store.pinAndLoad("source-topic-id", Set.of(0))).containsEntry(0, 0L);

    assertThatThrownBy(() -> transactions.execute(ignored -> handler.persist(envelope, 0, 0L)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("noncontiguous Kafka offset");
    assertThat(store.pinAndLoad("source-topic-id", Set.of(0))).containsEntry(0, 0L);
    assertThat(count("matching_event_inbox")).isZero();
    assertThat(count("trades")).isZero();
    assertThat(count("order_fills")).isZero();
    assertThat(count("matching_order_projections")).isZero();
  }

  @Test
  void crashBeforeCommitRollsBackInboxTradeFillsProjectionsAndProgress() throws Exception {
    final FinalMatchingEventEnvelope envelope = tradeEnvelope();

    assertThatThrownBy(
            () ->
                transactions.executeWithoutResult(
                    ignored -> {
                      assertThat(handler.persist(envelope, 0, 0L))
                          .isEqualTo(MatchingEventPersistenceOutcome.APPLIED);
                      throw new IllegalStateException("Test injected a crash before commit");
                    }))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Test injected a crash before commit");

    assertThat(count("matching_event_inbox")).isZero();
    assertThat(count("trades")).isZero();
    assertThat(count("order_fills")).isZero();
    assertThat(count("matching_order_projections")).isZero();
    assertThat(count("matching_consumer_progress")).isZero();
  }

  @Test
  void committedReplayAdvancesTransportProgressWithoutDuplicatingTradeFacts() throws Exception {
    final FinalMatchingEventEnvelope envelope = tradeEnvelope();
    final MatchingEventPersistenceOutcome first =
        transactions.execute(ignored -> handler.persist(envelope, 0, 0L));
    final MatchingEventPersistenceOutcome replay =
        transactions.execute(ignored -> handler.persist(envelope, 0, 1L));

    assertThat(first).isEqualTo(MatchingEventPersistenceOutcome.APPLIED);
    assertThat(replay).isEqualTo(MatchingEventPersistenceOutcome.DUPLICATE);
    assertThat(count("matching_event_inbox")).isEqualTo(1);
    assertThat(count("trades")).isEqualTo(1);
    assertThat(count("order_fills")).isEqualTo(2);
    assertThat(count("matching_order_projections")).isEqualTo(2);
    assertThat(
            jdbcTemplate.queryForObject(
                "SELECT last_processed_offset FROM persistence.matching_consumer_progress "
                    + "WHERE partition_id = 0",
                Long.class))
        .isEqualTo(1L);
  }

  @Test
  @Timeout(value = 1, unit = TimeUnit.MINUTES)
  void simultaneousSameEventClaimsCommitOnlyOneSetOfFacts() throws Exception {
    final FinalMatchingEventEnvelope envelope = tradeEnvelope();
    try (Connection gate = dataSource.getConnection()) {
      gate.setAutoCommit(false);
      try (var statement = gate.createStatement()) {
        statement.execute("LOCK TABLE persistence.matching_event_inbox IN SHARE MODE");
      }
      try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
        final var first = workers.submit(
            () -> transactions.execute(ignored -> handler.persist(envelope, 0, 0L)));
        final var second = workers.submit(
            () -> transactions.execute(ignored -> handler.persist(envelope, 0, 0L)));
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
    assertThat(count("matching_event_inbox")).isOne();
    assertThat(count("trades")).isOne();
    assertThat(count("order_fills")).isEqualTo(2);
    assertThat(count("matching_order_projections")).isEqualTo(2);
    assertThat(count("matching_consumer_progress")).isOne();
    assertThat(jdbcTemplate.queryForObject(
        "SELECT last_processed_offset FROM persistence.matching_consumer_progress "
            + "WHERE partition_id = 0", Long.class)).isZero();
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

  @Test
  void gapRejectsCommitUntilMissingKafkaOffsetIsProcessed() throws Exception {
    final FinalMatchingEventEnvelope envelope = tradeEnvelope();
    final MatchingEventPersistenceOutcome first =
        transactions.execute(ignored -> handler.persist(envelope, 0, 0L));
    assertThat(first).isEqualTo(MatchingEventPersistenceOutcome.APPLIED);

    assertThatThrownBy(() -> transactions.execute(ignored -> handler.persist(envelope, 0, 2L)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("noncontiguous Kafka offset");
    assertThat(jdbcTemplate.queryForObject(
        "SELECT last_processed_offset FROM persistence.matching_consumer_progress "
            + "WHERE partition_id = 0", Long.class)).isZero();
    assertThat(count("matching_event_inbox")).isOne();
    assertThat(count("trades")).isOne();

    final MatchingEventPersistenceOutcome missing =
        transactions.execute(ignored -> handler.persist(envelope, 0, 1L));
    final MatchingEventPersistenceOutcome next =
        transactions.execute(ignored -> handler.persist(envelope, 0, 2L));
    assertThat(missing).isEqualTo(MatchingEventPersistenceOutcome.DUPLICATE);
    assertThat(next).isEqualTo(MatchingEventPersistenceOutcome.DUPLICATE);
    assertThat(jdbcTemplate.queryForObject(
        "SELECT last_processed_offset FROM persistence.matching_consumer_progress "
            + "WHERE partition_id = 0", Long.class)).isEqualTo(2L);
  }

  private int count(String table) {
    return jdbcTemplate.queryForObject(
        "SELECT COUNT(*) FROM persistence." + table, Integer.class);
  }

  private FinalMatchingEventEnvelope tradeEnvelope() throws Exception {
    return FinalMatchingEventEnvelope.parse(
        MatchingEvent.newBuilder()
            .setSchemaVersion(1)
            .setIdentityVersion(1)
            .setEventId(
                ByteString.copyFrom(
                    MatchingEventIdentityV1.eventId(
                        TRADING_SESSION_ID, PARTITION_ID, SOURCE_COMMAND_ID, OUTPUT_INDEX)))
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
                    .setTradeId(
                        ByteString.copyFrom(
                            MatchingEventIdentityV1.tradeId(
                                TRADING_SESSION_ID,
                                PARTITION_ID,
                                SOURCE_COMMAND_ID,
                                MATCH_INDEX)))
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
                    .setMatchIndex(MATCH_INDEX)
                    .setAggressorSide(Side.SIDE_BUY)
                    .setQuantityShares(100L)
                    .setPriceUnits(1_000_000L))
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
