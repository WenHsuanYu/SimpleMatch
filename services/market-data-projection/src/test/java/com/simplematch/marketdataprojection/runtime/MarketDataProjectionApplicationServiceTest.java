package com.simplematch.marketdataprojection.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.contracts.common.v2.Side;
import com.simplematch.contracts.common.v2.VenueInstrument;
import com.simplematch.contracts.marketdata.runtime.v1.MarketDataSnapshot;
import com.simplematch.contracts.matching.runtime.v1.ArtifactIdentity;
import com.simplematch.contracts.matching.runtime.v1.DeterministicEventConflictException;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.MatchingEvent;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventIdentityV1;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventType;
import com.simplematch.contracts.matching.runtime.v1.OrderRested;
import com.simplematch.contracts.matching.runtime.v1.TradeExecuted;
import com.simplematch.contracts.matching.runtime.v1.TradeLeg;
import com.simplematch.contracts.matching.runtime.v1.TradeLegState;
import com.simplematch.marketdataprojection.store.JdbcMarketDataProjectionStore;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;

/** Verifies the public transaction seam for the rebuildable runtime market-data projection. */
class MarketDataProjectionApplicationServiceTest {
  private static final ArtifactIdentity ARTIFACT =
      ArtifactIdentity.newBuilder()
          .setTradingDay("2026-08-11")
          .setContentSha256("7cd06c51691bcde248e606ed1adfaddc4bd10ece582a6803fd2f04155a032943")
          .build();
  private static final String BUY_ORDER_ID = "0198a001-0000-7000-8000-000000000011";
  private static final String SELL_ORDER_ID = "0198a001-0000-7000-8000-000000000012";
  private static final String ACCOUNT_ID = "0198a001-0000-7000-8000-0000000000aa";
  private static final String BUY_COMMAND_ID = "0198a001-0000-7000-8000-000000000001";
  private static final String SELL_COMMAND_ID = "0198a001-0000-7000-8000-000000000002";
  private static final String TRADE_COMMAND_ID = "0198a001-0000-7000-8000-000000000003";

  private JdbcTemplate jdbcTemplate;
  private DriverManagerDataSource dataSource;
  private MarketDataProjectionApplicationService service;

  @BeforeEach
  void setUp() {
    dataSource = PostgresTestDatabase.create("market-data-projection");
    Flyway.configure()
        .dataSource(dataSource)
        .schemas("market_data_projection")
        .defaultSchema("market_data_projection")
        .locations("classpath:db/migration/market-data-projection")
        .load()
        .migrate();
    jdbcTemplate = new JdbcTemplate(dataSource);
    service =
        new MarketDataProjectionApplicationService(
            new JdbcMarketDataProjectionStore(jdbcTemplate),
            new TransactionTemplate(new DataSourceTransactionManager(dataSource)),
            Clock.fixed(Instant.parse("2026-08-11T01:02:03Z"), ZoneOffset.UTC));
  }

  @Test
  void publishesCompleteTopFiveSnapshotForEachAppliedMatchingEvent() throws Exception {
    service.project(
        rested(BUY_COMMAND_ID, BUY_ORDER_ID, Side.SIDE_BUY, 100_000L, 100L, 10L), 0, 10L);
    service.project(
        rested(SELL_COMMAND_ID, SELL_ORDER_ID, Side.SIDE_SELL, 102_000L, 200L, 11L), 0, 11L);

    final MarketDataProjectionResult result = service.project(trade(), 0, 12L);

    assertThat(result.applied()).isTrue();
    final MarketDataSnapshotView snapshot = result.snapshot().orElseThrow();
    assertThat(snapshot.instrumentSequence()).isEqualTo(3L);
    assertThat(snapshot.lastTrade()).contains(new LastTrade(100_000L, 100L));
    assertThat(snapshot.bids()).isEmpty();
    assertThat(snapshot.asks()).containsExactly(new PriceLevel(102_000L, 200L));
    assertThat(snapshot.isCompleteSnapshot()).isTrue();
    assertThat(count("market_data_events_outbox")).isEqualTo(3);
    final MarketDataSnapshot published =
        MarketDataSnapshot.parseFrom(
            jdbcTemplate.queryForObject(
                "SELECT payload FROM market_data_projection.market_data_events_outbox "
                    + "WHERE source_matching_event_id = ?",
                byte[].class,
                eventId(TRADE_COMMAND_ID)));
    assertThat(published.getSchemaVersion()).isEqualTo(1);
    assertThat(published.getIsSnapshot()).isTrue();
    assertThat(published.getInstrumentSequence()).isEqualTo(3L);
    assertThat(published.getAsksList())
        .singleElement()
        .satisfies(level -> assertThat(level.getPriceUnits()).isEqualTo(102_000L));
  }

  @Test
  void acceptsAnExactReplayWithoutAdvancingItsInstrumentSequenceOrOutbox() throws Exception {
    final FinalMatchingEventEnvelope event =
        rested(BUY_COMMAND_ID, BUY_ORDER_ID, Side.SIDE_BUY, 100_000L, 100L, 10L);

    assertThat(service.project(event, 0, 10L).applied()).isTrue();
    assertThat(service.project(event, 0, 10L).applied()).isFalse();

    assertThat(count("market_data_events_outbox")).isEqualTo(1);
    assertThat(
            jdbcTemplate.queryForObject(
                "SELECT instrument_sequence FROM market_data_projection.instrument_market_data "
                    + "WHERE venue_mic = 'XTAI' AND symbol = '2330'",
                Long.class))
        .isEqualTo(1L);
  }

  @Test
  void consumesAnEquivalentReplayAtNewKafkaOffsetWithoutSkippingTheNextEvent()
      throws Exception {
    final FinalMatchingEventEnvelope original =
        rested(BUY_COMMAND_ID, BUY_ORDER_ID, Side.SIDE_BUY, 100_000L, 100L, 10L);
    assertThat(service.project(original, 0, 10L).applied()).isTrue();
    assertThat(service.project(original, 0, 11L).applied()).isFalse();
    assertThat(
            service.project(
                    rested(SELL_COMMAND_ID, SELL_ORDER_ID, Side.SIDE_SELL, 102_000L, 200L, 11L),
                    0,
                    12L)
                .applied())
        .isTrue();

    assertThat(count("market_data_events_outbox")).isEqualTo(2);
    assertThat(
            jdbcTemplate.queryForObject(
                "SELECT last_processed_offset FROM"
                    + " market_data_projection.partition_projection_progress WHERE partition_id ="
                    + " 0",
                Long.class))
        .isEqualTo(12L);
    assertThat(
            jdbcTemplate.queryForObject(
                "SELECT recovery_state FROM market_data_projection.partition_projection_progress "
                    + "WHERE partition_id = 0",
                String.class))
        .isEqualTo("READY");
  }

  @Test
  void duplicateReplayCannotSkipAnOffsetGapOrRestoreResyncCheckpoint() throws Exception {
    final FinalMatchingEventEnvelope original =
        rested(BUY_COMMAND_ID, BUY_ORDER_ID, Side.SIDE_BUY, 100_000L, 100L, 10L);
    assertThat(service.project(original, 0, 10L).applied()).isTrue();

    assertThatThrownBy(() -> service.project(original, 0, 12L))
        .isInstanceOf(MarketDataProjectionGapException.class);
    assertThatThrownBy(() -> service.project(original, 0, 11L))
        .isInstanceOf(MarketDataProjectionGapException.class);

    assertThat(
            jdbcTemplate.queryForObject(
                "SELECT last_processed_offset FROM"
                    + " market_data_projection.partition_projection_progress WHERE partition_id ="
                    + " 0",
                Long.class))
        .isEqualTo(10L);
    assertThat(
            jdbcTemplate.queryForObject(
                "SELECT recovery_state FROM market_data_projection.partition_projection_progress "
                    + "WHERE partition_id = 0",
                String.class))
        .isEqualTo("RESYNC_REQUIRED");
    assertThat(count("market_data_events_outbox")).isEqualTo(1);
  }

  @Test
  void replayFromAnOlderKafkaOffsetCannotRegressTheCheckpoint() throws Exception {
    final FinalMatchingEventEnvelope original =
        rested(BUY_COMMAND_ID, BUY_ORDER_ID, Side.SIDE_BUY, 100_000L, 100L, 10L);
    assertThat(service.project(original, 0, 10L).applied()).isTrue();
    assertThat(
            service.project(
                    rested(SELL_COMMAND_ID, SELL_ORDER_ID, Side.SIDE_SELL, 102_000L, 200L, 11L),
                    0,
                    11L)
                .applied())
        .isTrue();
    assertThat(service.project(original, 0, 10L).applied()).isFalse();

    assertThat(
            jdbcTemplate.queryForObject(
                "SELECT last_processed_offset FROM"
                    + " market_data_projection.partition_projection_progress WHERE partition_id ="
                    + " 0",
                Long.class))
        .isEqualTo(11L);
    assertThat(count("market_data_events_outbox")).isEqualTo(2);
  }

  @Test
  void refusesOneEventIdentityWithDifferentRawBytesWithoutPublishingAnotherSnapshot()
      throws Exception {
    service.project(
        rested(BUY_COMMAND_ID, BUY_ORDER_ID, Side.SIDE_BUY, 100_000L, 100L, 10L), 0, 10L);

    assertThatThrownBy(
            () ->
                service.project(
                    rested(BUY_COMMAND_ID, BUY_ORDER_ID, Side.SIDE_BUY, 101_000L, 100L, 10L),
                    0,
                    10L))
        .isInstanceOf(DeterministicEventConflictException.class);

    assertThat(count("market_data_events_outbox")).isEqualTo(1);
  }

  @Test
  void marksTheProjectionForResyncInsteadOfSilentlyApplyingAnOffsetGap() throws Exception {
    service.project(
        rested(BUY_COMMAND_ID, BUY_ORDER_ID, Side.SIDE_BUY, 100_000L, 100L, 10L), 0, 10L);

    assertThatThrownBy(
            () ->
                service.project(
                    rested(SELL_COMMAND_ID, SELL_ORDER_ID, Side.SIDE_SELL, 102_000L, 200L, 12L),
                    0,
                    12L))
        .isInstanceOf(MarketDataProjectionGapException.class);

    assertThat(
            jdbcTemplate.queryForObject(
                "SELECT recovery_state FROM market_data_projection.partition_projection_progress "
                    + "WHERE partition_id = 0",
                String.class))
        .isEqualTo("RESYNC_REQUIRED");
    assertThat(count("market_data_events_outbox")).isEqualTo(1);
  }

  @Test
  void rebuildPreservesPublicationIntentAndItsOriginalBytes() throws Exception {
    final FinalMatchingEventEnvelope event =
        rested(BUY_COMMAND_ID, BUY_ORDER_ID, Side.SIDE_BUY, 100_000L, 100L, 10L);
    service.project(event, 0, 10L);
    final JdbcMarketDataProjectionStore store = new JdbcMarketDataProjectionStore(jdbcTemplate);
    final List<RetainedIntent> original = retainedIntents();
    assertThat(original).hasSize(1);
    final MarketDataProjectionRebuildService rebuildService =
        new MarketDataProjectionRebuildService(
            store,
            new TransactionTemplate(new DataSourceTransactionManager(dataSource)),
            Optional.empty());

    rebuildService.resetForReplay();

    assertThat(count("matching_event_inbox")).isZero();
    assertThat(count("partition_projection_progress")).isZero();
    assertThat(count("order_book_entries")).isZero();
    assertThat(count("instrument_market_data")).isZero();
    assertThat(retainedIntents()).containsExactlyElementsOf(original);

    final MarketDataProjectionApplicationService replay =
        new MarketDataProjectionApplicationService(
            store,
            new TransactionTemplate(new DataSourceTransactionManager(dataSource)),
            Clock.fixed(Instant.parse("2026-08-11T02:02:03Z"), ZoneOffset.UTC));
    final MarketDataSnapshotView rebuilt = replay.project(event, 0, 10L).snapshot().orElseThrow();
    assertThat(rebuilt.instrumentSequence()).isEqualTo(1L);
    assertThat(rebuilt.generatedAtUnixMs())
        .isEqualTo(
            MarketDataSnapshot.parseFrom(original.getFirst().payload()).getGeneratedAtUnixMs());
    assertThat(rebuilt.bids()).containsExactly(new PriceLevel(100_000L, 100L));
    assertThat(retainedIntents()).containsExactlyElementsOf(original);
    assertThat(store.pendingRedisSnapshots(10))
        .singleElement()
        .satisfies(entry ->
            assertThat(entry.payload()).isEqualTo(original.getFirst().payload().toByteArray()));
    assertThat(count("market_data_events_outbox")).isEqualTo(1);
  }

  @Test
  void rebuildKeepsRetainedIntentAndRejectsDifferentBusinessContent() throws Exception {
    final FinalMatchingEventEnvelope event =
        rested(BUY_COMMAND_ID, BUY_ORDER_ID, Side.SIDE_BUY, 100_000L, 100L, 10L);
    service.project(event, 0, 10L);
    final JdbcMarketDataProjectionStore store = new JdbcMarketDataProjectionStore(jdbcTemplate);
    final List<RetainedIntent> original = retainedIntents();
    new MarketDataProjectionRebuildService(
            store,
            new TransactionTemplate(new DataSourceTransactionManager(dataSource)),
            Optional.empty())
        .resetForReplay();

    assertThatThrownBy(
            () ->
                service.project(
                    rested(BUY_COMMAND_ID, BUY_ORDER_ID, Side.SIDE_BUY, 101_000L, 100L, 10L),
                    0,
                    10L))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("conflicting market-data publication");
    assertThat(count("matching_event_inbox")).isZero();
    assertThat(count("order_book_entries")).isZero();
    assertThat(service.project(event, 0, 10L).applied()).isTrue();
    assertThat(retainedIntents()).containsExactlyElementsOf(original);
  }

  @Test
  void rebuildsPublicationHistoryAndCreatesOnlyTheNextMissingIntent() throws Exception {
    final FinalMatchingEventEnvelope buy =
        rested(BUY_COMMAND_ID, BUY_ORDER_ID, Side.SIDE_BUY, 100_000L, 100L, 10L);
    final FinalMatchingEventEnvelope sell =
        rested(SELL_COMMAND_ID, SELL_ORDER_ID, Side.SIDE_SELL, 102_000L, 200L, 11L);
    final JdbcMarketDataProjectionStore store = new JdbcMarketDataProjectionStore(jdbcTemplate);
    service.project(buy, 0, 10L);
    service.project(sell, 0, 11L);
    final List<RetainedIntent> original = retainedIntents();
    assertThat(original).hasSize(2);
    new MarketDataProjectionRebuildService(
            store,
            new TransactionTemplate(new DataSourceTransactionManager(dataSource)),
            Optional.empty())
        .resetForReplay();

    final MarketDataProjectionApplicationService replay =
        new MarketDataProjectionApplicationService(
            store,
            new TransactionTemplate(new DataSourceTransactionManager(dataSource)),
            Clock.fixed(Instant.parse("2026-08-11T02:02:03Z"), ZoneOffset.UTC));
    assertThat(replay.project(buy, 0, 10L).snapshot().orElseThrow().instrumentSequence())
        .isEqualTo(1L);
    assertThat(replay.project(sell, 0, 11L).snapshot().orElseThrow().instrumentSequence())
        .isEqualTo(2L);
    assertThat(retainedIntents()).containsExactlyElementsOf(original);
    final MarketDataSnapshotView third = replay.project(trade(), 0, 12L).snapshot().orElseThrow();
    assertThat(third.instrumentSequence()).isEqualTo(3L);
    assertThat(third.bids()).isEmpty();
    assertThat(third.asks()).containsExactly(new PriceLevel(102_000L, 200L));
    assertThat(third.lastTrade()).contains(new LastTrade(100_000L, 100L));
    assertThat(retainedIntents()).hasSize(3).containsAll(original);
    assertThat(count("market_data_events_outbox")).isEqualTo(3);
  }

  @Test
  void refusesRebuiltSourceIdentityWithDifferentInstrumentAndRollsBack() throws Exception {
    final FinalMatchingEventEnvelope event =
        rested(BUY_COMMAND_ID, BUY_ORDER_ID, Side.SIDE_BUY, 100_000L, 100L, 10L);
    service.project(event, 0, 10L);
    final JdbcMarketDataProjectionStore store = new JdbcMarketDataProjectionStore(jdbcTemplate);
    final List<RetainedIntent> original = retainedIntents();
    new MarketDataProjectionRebuildService(
            store,
            new TransactionTemplate(new DataSourceTransactionManager(dataSource)),
            Optional.empty())
        .resetForReplay();

    final FinalMatchingEventEnvelope conflicting =
        FinalMatchingEventEnvelope.parse(
            event.event().toBuilder()
                .setOrderRested(
                    event.event().getOrderRested().toBuilder()
                        .setInstrument(
                            VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2331")))
                .build()
                .toByteArray());

    assertThatThrownBy(() -> service.project(conflicting, 0, 10L))
        .isInstanceOf(IllegalStateException.class);
    assertThat(retainedIntents()).containsExactlyElementsOf(original);
    assertThat(count("matching_event_inbox")).isZero();
    assertThat(count("partition_projection_progress")).isZero();
    assertThat(count("order_book_entries")).isZero();
    assertThat(count("instrument_market_data")).isZero();
  }

  @Test
  void rejectsChangedSourceBytesEvenWhenTheRebuiltTopFiveIsIdentical() throws Exception {
    final List<FinalMatchingEventEnvelope> history = new ArrayList<>();
    for (int index = 0; index < 6; index++) {
      final long offset = 10L + index;
      final FinalMatchingEventEnvelope event =
          rested(
              "0198a001-0000-7000-8000-00000000000" + (index + 1),
              "0198a001-0000-7000-8000-00000000001" + (index + 1),
              Side.SIDE_BUY,
              100_000L - index * 1_000L,
              100L,
              offset);
      history.add(event);
      service.project(event, 0, offset);
    }
    final JdbcMarketDataProjectionStore store = new JdbcMarketDataProjectionStore(jdbcTemplate);
    final List<RetainedIntent> original = retainedIntents();
    new MarketDataProjectionRebuildService(
            store,
            new TransactionTemplate(new DataSourceTransactionManager(dataSource)),
            Optional.empty())
        .resetForReplay();
    for (int index = 0; index < 5; index++) {
      service.project(history.get(index), 0, 10L + index);
    }
    final MatchingEvent sixth = history.getLast().event();
    final FinalMatchingEventEnvelope changed =
        FinalMatchingEventEnvelope.parse(
            sixth.toBuilder()
                .setOrderRested(sixth.getOrderRested().toBuilder().setLeavesQuantityShares(999L))
                .build()
                .toByteArray());

    assertThatThrownBy(() -> service.project(changed, 0, 15L))
        .isInstanceOf(IllegalStateException.class);
    assertThat(count("matching_event_inbox")).isEqualTo(5);
    assertThat(count("order_book_entries")).isEqualTo(5);
    assertThat(retainedIntents()).containsExactlyElementsOf(original);
    assertThat(
            service
                .project(history.getLast(), 0, 15L)
                .snapshot()
                .orElseThrow()
                .instrumentSequence())
        .isEqualTo(6L);
    assertThat(count("order_book_entries")).isEqualTo(6);
  }

  @Test
  void rollsBackAnIntentAndProjectionWhenTheFinalCheckpointWriteFails() throws Exception {
    service.project(
        rested(BUY_COMMAND_ID, BUY_ORDER_ID, Side.SIDE_BUY, 100_000L, 100L, 10L), 0, 10L);
    final JdbcMarketDataProjectionStore store = new JdbcMarketDataProjectionStore(jdbcTemplate);
    final List<RetainedIntent> original = retainedIntents();
    final var originalCache = store.pendingRedisSnapshots(10);
    jdbcTemplate.execute(
        """
        ALTER TABLE market_data_projection.partition_projection_progress
        ADD CONSTRAINT test_reject_next_progress CHECK (last_processed_offset <> 11)
        """);
    final FinalMatchingEventEnvelope next =
        rested(SELL_COMMAND_ID, SELL_ORDER_ID, Side.SIDE_SELL, 102_000L, 200L, 11L);

    assertThatThrownBy(() -> service.project(next, 0, 11L))
        .isInstanceOf(DataIntegrityViolationException.class);

    assertThat(retainedIntents()).containsExactlyElementsOf(original);
    assertThat(store.pendingRedisSnapshots(10)).containsExactlyElementsOf(originalCache);
    assertThat(count("matching_event_inbox")).isEqualTo(1);
    assertThat(count("order_book_entries")).isEqualTo(1);
    assertThat(jdbcTemplate.queryForObject(
        "SELECT last_processed_offset FROM market_data_projection.partition_projection_progress",
        Long.class)).isEqualTo(10L);

    jdbcTemplate.execute(
        """
        ALTER TABLE market_data_projection.partition_projection_progress
        DROP CONSTRAINT test_reject_next_progress
        """);
    assertThat(service.project(next, 0, 11L).snapshot().orElseThrow().instrumentSequence())
        .isEqualTo(2L);
    assertThat(count("market_data_events_outbox")).isEqualTo(2);
  }

  @Test
  void independentProjectionInstancesPreserveAssignedPartitionOrderAcrossHandoff()
      throws Exception {
    final JdbcMarketDataProjectionStore store = new JdbcMarketDataProjectionStore(jdbcTemplate);
    final MarketDataProjectionApplicationService other =
        new MarketDataProjectionApplicationService(
            store,
            new TransactionTemplate(new DataSourceTransactionManager(dataSource)),
            Clock.fixed(Instant.parse("2026-08-11T01:02:03Z"), ZoneOffset.UTC));
    final FinalMatchingEventEnvelope first =
        rested(BUY_COMMAND_ID, BUY_ORDER_ID, Side.SIDE_BUY, 100_000L, 100L, 10L);
    final FinalMatchingEventEnvelope differentInstrument =
        FinalMatchingEventEnvelope.parse(
            rested(
                    TRADE_COMMAND_ID,
                    "0198a001-0000-7000-8000-000000000013",
                    Side.SIDE_BUY,
                    50_000L,
                    300L,
                    20L)
                .event()
                .toBuilder()
                .setPartitionId(1)
                .setEventId(
                    ByteString.copyFrom(
                        MatchingEventIdentityV1.eventId(
                            "2026-08-11-regular", 1, UUID.fromString(TRADE_COMMAND_ID), 0)))
                .setOrderRested(
                    OrderRested.newBuilder()
                        .setOrderId("0198a001-0000-7000-8000-000000000013")
                        .setAccountId(ACCOUNT_ID)
                        .setInstrument(
                            VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2331"))
                        .setSide(Side.SIDE_BUY)
                        .setRestingPriceUnits(50_000L)
                        .setLeavesQuantityShares(300L))
                .build()
                .toByteArray());
    try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
      final var partitionZero = executor.submit(() -> service.project(first, 0, 10L));
      final var partitionOne = executor.submit(() -> other.project(differentInstrument, 1, 20L));
      assertThat(
              partitionZero.get(10, TimeUnit.SECONDS).snapshot().orElseThrow().instrumentSequence())
          .isEqualTo(1L);
      assertThat(
              partitionOne.get(10, TimeUnit.SECONDS).snapshot().orElseThrow().instrumentSequence())
          .isEqualTo(1L);
    }
    assertThat(other.project(first, 0, 10L).applied()).isFalse();
    final var next =
        other.project(rested(SELL_COMMAND_ID, SELL_ORDER_ID, Side.SIDE_SELL, 102_000L, 200L, 11L),
            0, 11L).snapshot().orElseThrow();
    assertThat(next.instrumentSequence()).isEqualTo(2L);
    assertThat(next.bids()).containsExactly(new PriceLevel(100_000L, 100L));
    assertThat(next.asks()).containsExactly(new PriceLevel(102_000L, 200L));
    assertThat(count("market_data_events_outbox")).isEqualTo(3);
    assertThat(jdbcTemplate.queryForList(
        """
        SELECT last_processed_offset FROM market_data_projection.partition_projection_progress
        ORDER BY partition_id
        """, Long.class)).containsExactly(11L, 20L);
  }

  private List<RetainedIntent> retainedIntents() {
    return jdbcTemplate.query(
        """
        SELECT event_id, source_matching_event_id, message_key, topic, payload,
               created_at_unix_ms, source_payload_sha256
        FROM market_data_projection.market_data_events_outbox
        ORDER BY event_id
        """,
        (row, ignored) ->
            new RetainedIntent(
                ByteString.copyFrom(row.getBytes("event_id")),
                ByteString.copyFrom(row.getBytes("source_matching_event_id")),
                row.getString("message_key"),
                row.getString("topic"),
                ByteString.copyFrom(row.getBytes("payload")),
                row.getLong("created_at_unix_ms"),
                ByteString.copyFrom(row.getBytes("source_payload_sha256"))));
  }

  private record RetainedIntent(
      ByteString eventId,
      ByteString sourceEventId,
      String key,
      String topic,
      ByteString payload,
      long createdAtUnixMs,
      ByteString sourcePayloadSha256) {}

  private int count(String table) {
    return jdbcTemplate.queryForObject(
        "SELECT COUNT(*) FROM market_data_projection." + table, Integer.class);
  }

  private FinalMatchingEventEnvelope rested(
      String commandId,
      String orderId,
      Side side,
      long priceUnits,
      long leaves,
      long sourceOffset)
      throws Exception {
    return envelope(
        commandId,
        sourceOffset,
        MatchingEventType.MATCHING_EVENT_TYPE_ORDER_RESTED,
        MatchingEvent.newBuilder()
            .setOrderRested(
                OrderRested.newBuilder()
                    .setOrderId(orderId)
                    .setAccountId(ACCOUNT_ID)
                    .setInstrument(instrument())
                    .setSide(side)
                    .setRestingPriceUnits(priceUnits)
                    .setLeavesQuantityShares(leaves)));
  }

  private FinalMatchingEventEnvelope trade() throws Exception {
    final UUID commandId = UUID.fromString(TRADE_COMMAND_ID);
    return envelope(
        TRADE_COMMAND_ID,
        12L,
        MatchingEventType.MATCHING_EVENT_TYPE_TRADE_EXECUTED,
        MatchingEvent.newBuilder()
            .setTradeExecuted(
                TradeExecuted.newBuilder()
                    .setTradeId(
                        ByteString.copyFrom(
                            MatchingEventIdentityV1.tradeId("2026-08-11-regular", 0, commandId, 0)))
                    .setMatchIndex(0)
                    .setInstrument(instrument())
                    .setAggressorSide(Side.SIDE_SELL)
                    .setQuantityShares(100L)
                    .setPriceUnits(100_000L)
                    .setMaker(leg(BUY_ORDER_ID, Side.SIDE_BUY, 0L))
                    .setTaker(leg(SELL_ORDER_ID, Side.SIDE_SELL, 100L))));
  }

  private FinalMatchingEventEnvelope envelope(
      String commandId,
      long sourceOffset,
      MatchingEventType type,
      MatchingEvent.Builder builder)
      throws Exception {
    return FinalMatchingEventEnvelope.parse(
        builder
            .setSchemaVersion(1)
            .setIdentityVersion(1)
            .setEventId(ByteString.copyFrom(eventId(commandId)))
            .setTradingSessionId("2026-08-11-regular")
            .setPartitionId(0)
            .setSourceCommandId(commandId)
            .setSourceInputOffset(sourceOffset)
            .setOutputIndex(0)
            .setArtifactIdentity(ARTIFACT)
            .setRoutingAlgorithmVersion("stable-least-loaded-v1")
            .setEventType(type)
            .build()
            .toByteArray());
  }

  private byte[] eventId(String commandId) {
    return MatchingEventIdentityV1.eventId(
        "2026-08-11-regular", 0, UUID.fromString(commandId), 0);
  }

  private VenueInstrument instrument() {
    return VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2330").build();
  }

  private TradeLeg leg(String orderId, Side side, long leaves) {
    return TradeLeg.newBuilder()
        .setOrderId(orderId)
        .setAccountId(ACCOUNT_ID)
        .setSide(side)
        .setCumulativeQuantityShares(100L)
        .setLeavesQuantityShares(leaves)
        .setAveragePriceUnits(100_000L)
        .setResultingState(
            leaves == 0L
                ? TradeLegState.TRADE_LEG_STATE_FILLED
                : TradeLegState.TRADE_LEG_STATE_PARTIALLY_FILLED)
        .build();
  }
}
