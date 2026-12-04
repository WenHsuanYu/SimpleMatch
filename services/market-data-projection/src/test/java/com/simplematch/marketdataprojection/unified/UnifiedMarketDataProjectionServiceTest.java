package com.simplematch.marketdataprojection.unified;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

import com.google.protobuf.ByteString;
import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.contracts.common.v2.Side;
import com.simplematch.contracts.common.v2.VenueInstrument;
import com.simplematch.contracts.matching.runtime.v1.ArtifactIdentity;
import com.simplematch.contracts.matching.runtime.v1.CancellationReason;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.MatchingEvent;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventIdentityV1;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventType;
import com.simplematch.contracts.matching.runtime.v1.OrderRested;
import com.simplematch.contracts.matching.runtime.v1.OrderTerminal;
import com.simplematch.contracts.matching.runtime.v1.TradeExecuted;
import com.simplematch.contracts.matching.runtime.v1.TradeLeg;
import com.simplematch.contracts.matching.runtime.v1.TradeLegState;
import com.simplematch.marketdataprojection.runtime.UnifiedMarketDataProjectionService;
import com.simplematch.marketdataprojection.store.JdbcUnifiedMarketDataProjectionStore;
import com.simplematch.marketdataprojection.unified.rebuild.UnifiedMarketDataRebuildQuiescence;
import com.simplematch.marketdataprojection.unified.rebuild.UnifiedMarketDataRebuildService;
import com.simplematch.marketdataprojection.unified.rebuild.UnifiedMarketDataRebuildSourceProof;
import com.simplematch.marketdataprojection.unified.source.UnifiedRetainedEventHistoryVerifier.VerifiedRecord;
import com.simplematch.marketdataprojection.unified.source.UnifiedSourceHistoryFingerprint;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;

/** Source-backed Unified Market Data assertions at the public PG transaction seam. */
class UnifiedMarketDataProjectionServiceTest {
  private static final String SESSION = "2026-08-11-regular";
  private static final String ACCOUNT = "0198a001-0000-7000-8000-0000000000aa";
  private static final String ROUTING = "stable-least-loaded-v1";
  private static final String ARTIFACT_SHA =
      "7cd06c51691bcde248e606ed1adfaddc4bd10ece582a6803fd2f04155a032943";
  private static final Clock CLOCK =
      Clock.fixed(Instant.parse("2026-08-11T01:02:03Z"), ZoneOffset.UTC);

  private JdbcTemplate jdbc;
  private DriverManagerDataSource dataSource;
  private UnifiedMarketDataProjectionService service;
  private JdbcUnifiedMarketDataProjectionStore store;

  @BeforeEach
  void setup() {
    dataSource = PostgresTestDatabase.create("market-data-projection");
    Flyway.configure().dataSource(dataSource)
        .schemas("market_data_projection")
        .defaultSchema("market_data_projection")
        .locations("classpath:db/migration/market-data-projection").load().migrate();
    jdbc = new JdbcTemplate(dataSource);
    store = new JdbcUnifiedMarketDataProjectionStore(jdbc);
    service = new UnifiedMarketDataProjectionService(
        store, new TransactionTemplate(new DataSourceTransactionManager(dataSource)), CLOCK);
  }

  @Test
  void rejectsUnpinnedInitialOffsetAndDoesNotCreateGeneration() throws Exception {
    assertThatThrownBy(() -> service.project(rested(1, 0), 0, 7))
        .isInstanceOf(IllegalStateException.class);
    assertThat(count("unified_generation")).isZero();
    assertThat(count("unified_source_inbox")).isZero();
    assertThat(count("unified_partition_progress")).isZero();
  }

  @Test
  void persistsNoVisibleChangeAndDoesNotAdvancePublicSequence() throws Exception {
    assertThat(service.project(noOpCancellation(1, 0), 0, 0).applied()).isFalse();
    assertThat(store.latestSnapshots()).isEmpty();
    assertThat(service.project(rested(2, 1), 0, 1).applied()).isTrue();
    assertThat(service.project(noOpCancellation(3, 2), 0, 2).applied()).isFalse();
    assertThat(store.latestSnapshots()).singleElement().satisfies(snapshot -> {
      assertThat(snapshot.getInstrumentSequence()).isEqualTo(1);
      assertThat(snapshot.getBidsList()).singleElement().satisfies(
          level -> assertThat(level.getQuantityShares()).isEqualTo(100));
      assertThat(snapshot.getSourceKafkaOffset()).isEqualTo(1);
    });
    assertThat(count("unified_source_inbox")).isEqualTo(3);
    assertThat(nextOffset(0)).isEqualTo(3);
    assertThat(count("market_data_events_outbox")).isZero();
    assertThat(count("unified_generation")).isEqualTo(1);
  }

  @Test
  void duplicatePhysicalReplayDoesNotApplyTwiceAndDetectsChangedBytes()
      throws Exception {
    final var first = rested(1, 0);
    assertThat(service.project(first, 0, 0).applied()).isTrue();
    assertThat(service.project(first, 0, 0).applied()).isFalse();
    assertThat(service.project(first, 0, 1).applied()).isFalse();
    assertThat(nextOffset(0)).isEqualTo(2);
    assertThat(count("unified_source_inbox")).isEqualTo(2);
    assertThat(store.latestSnapshots().getFirst().getInstrumentSequence()).isEqualTo(1);

    final var changed = rested(1, 0, 200L);
    assertThatThrownBy(() -> service.project(changed, 0, 2))
        .isInstanceOf(IllegalStateException.class);
    assertThat(nextOffset(0)).isEqualTo(2);
    assertThat(count("unified_source_inbox")).isEqualTo(2);
  }

  @Test
  void persistsEveryPhysicalSourceByteInTheTransactionalPrefixFingerprint() throws Exception {
    final var first = rested(1, 0);
    final var second = noOpCancellation(3, 1);
    service.project(first, 0, 0);
    final byte[] one = UnifiedSourceHistoryFingerprint.advance(
        UnifiedSourceHistoryFingerprint.empty(), first.eventIdBytes(), first.payloadSha256());
    assertThat(store.sourceCheckpoint(0).prefixSha256().toByteArray()).isEqualTo(one);
    assertThat(store.sourceCheckpoint(0).expectedNext()).isEqualTo(1L);

    service.project(second, 0, 1);
    final byte[] two = UnifiedSourceHistoryFingerprint.advance(
        one, second.eventIdBytes(), second.payloadSha256());
    assertThat(store.sourceCheckpoint(0).prefixSha256().toByteArray()).isEqualTo(two);
    assertThat(store.sourceCheckpoint(0).expectedNext()).isEqualTo(2L);
    service.project(second, 0, 1);
    assertThat(store.sourceCheckpoint(0).prefixSha256().toByteArray()).isEqualTo(two);
    assertThat(store.sourceCheckpoint(4).expectedNext()).isZero();
  }

  @Test
  void rejectsAnUnexpectedInboxPositionBeyondTheDurableCheckpoint() throws Exception {
    service.project(rested(1, 0), 0, 0);
    jdbc.update(
        """
        INSERT INTO market_data_projection.unified_source_inbox
          (partition_id, offset_value, event_id, payload_sha256,
           source_input_offset, generation_id, received_at_unix_ms)
        SELECT partition_id, 8, event_id, payload_sha256,
               source_input_offset, generation_id, received_at_unix_ms
        FROM market_data_projection.unified_source_inbox
        WHERE partition_id = 0 AND offset_value = 0
        """);

    assertThatThrownBy(() -> store.sourceCheckpoint(0))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Inbox");
  }

  @Test
  void rejectsChangedInboxPayloadHashWithAnUnchangedCheckpoint() throws Exception {
    service.project(rested(1, 0), 0, 0);
    jdbc.update(
        """
        UPDATE market_data_projection.unified_source_inbox
        SET payload_sha256 = ?
        WHERE partition_id = 0 AND offset_value = 0
        """,
        new byte[32]);

    assertThatThrownBy(() -> store.sourceCheckpoint(0))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Inbox");
  }

  @Test
  void rejectsGapWithoutDamagingCommittedBookAndGeneration() throws Exception {
    service.project(rested(1, 0), 0, 0);
    final var generation = generation();
    assertThatThrownBy(() -> service.project(rested(2, 2), 0, 2))
        .isInstanceOf(IllegalStateException.class);
    assertThat(generation()).isEqualTo(generation);
    assertThat(nextOffset(0)).isEqualTo(1);
    assertThat(count("unified_order_book_entries")).isEqualTo(1);
    assertThat(store.latestSnapshots()).hasSize(1);
  }

  @Test
  void rollsBackBookInboxViewProgressAndGenerationOnCheckpointFailure() throws Exception {
    jdbc.execute("ALTER TABLE market_data_projection.unified_partition_progress "
        + "ADD CONSTRAINT reject_initial_checkpoint CHECK (expected_next_offset <> 1)");
    assertThatThrownBy(() -> service.project(rested(1, 0), 0, 0))
        .isInstanceOf(DataIntegrityViolationException.class);
    assertThat(count("unified_generation")).isZero();
    assertThat(count("unified_source_inbox")).isZero();
    assertThat(count("unified_order_book_entries")).isZero();
    assertThat(count("unified_instrument_latest")).isZero();
    assertThat(count("unified_partition_progress")).isZero();
  }

  @Test
  void restartKeepsGenerationAndLatestSnapshotWithoutRepeatingBusinessEffect()
      throws Exception {
    final var first = rested(1, 0);
    service.project(first, 0, 0);
    final var generation = generation();
    final var snapshot = store.latestSnapshots().getFirst();
    final var another = new JdbcUnifiedMarketDataProjectionStore(new JdbcTemplate(dataSource));
    final var restarted = new UnifiedMarketDataProjectionService(
        another, new TransactionTemplate(new DataSourceTransactionManager(dataSource)), CLOCK);
    assertThat(restarted.project(first, 0, 0).applied()).isFalse();
    assertThat(another.latestSnapshots()).containsExactly(snapshot);
    assertThat(generation()).isEqualTo(generation);
    assertThat(nextOffset(0)).isEqualTo(1);
  }

  @Test
  void verifiedRebuildChangesOnlyUnifiedGenerationAndRequiresTransaction() throws Exception {
    assertThat(store.nextSourceOffset(0)).isZero();
    service.project(rested(1, 0), 0, 0);
    final var before = generation();
    assertThat(store.nextSourceOffset(0)).isEqualTo(1);
    final UUID legacyOrder = UUID.fromString("0198a001-0000-7000-8000-000000000099");
    jdbc.update(
        """
        INSERT INTO market_data_projection.order_book_entries (
          order_id, venue_mic, symbol, side, price_units, leaves_quantity_shares, last_event_id
        ) VALUES (?, 'XTAI', '2330', 'B', 100000, 1, ?)
        """,
        legacyOrder, new byte[32]);

    assertThatThrownBy(() -> store.resetForVerifiedRebuild(8))
        .isInstanceOf(IllegalStateException.class);
    new TransactionTemplate(new DataSourceTransactionManager(dataSource))
        .executeWithoutResult(ignored -> store.resetForVerifiedRebuild(8));

    assertThat(generation()).isNotEqualTo(before);
    assertThat(store.nextSourceOffset(0)).isZero();
    assertThat(store.latestSnapshots()).isEmpty();
    assertThat(count("unified_source_inbox")).isZero();
    assertThat(count("unified_partition_progress")).isZero();
    assertThat(count("unified_order_book_entries")).isZero();
    assertThat(count("order_book_entries")).isEqualTo(1);
    assertThat(service.project(rested(1, 0), 0, 0).applied()).isTrue();
    assertThat(store.nextSourceOffset(0)).isEqualTo(1);
  }

  @Test
  void semanticallyImpossibleRetainedTradeCannotDestroyExistingGeneration() throws Exception {
    service.project(rested(1, 0), 0, 0);
    final var originalGeneration = generation();
    final var originalSnapshot = store.latestSnapshots().getFirst();
    final var originalPrefix = store.sourceCheckpoint(0).prefixSha256();
    final var proof = mock(UnifiedMarketDataRebuildSourceProof.class);
    final var impossibleTrade = trade(2, 0, 100_000);
    doAnswer(invocation -> {
      final Consumer<VerifiedRecord> replay = invocation.getArgument(1);
      replay.accept(new VerifiedRecord(impossibleTrade, 0, 0));
      return null;
    }).when(proof).verifyAndReplay(any(), any());
    final var rebuild = new UnifiedMarketDataRebuildService(
        mock(UnifiedMarketDataRebuildQuiescence.class), proof, store,
        new TransactionTemplate(new DataSourceTransactionManager(dataSource)), CLOCK);

    assertThatThrownBy(rebuild::rebuild)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("The maker order is missing or has an unexpected");
    assertThat(generation()).isEqualTo(originalGeneration);
    assertThat(store.latestSnapshots()).containsExactly(originalSnapshot);
    assertThat(store.sourceCheckpoint(0).prefixSha256()).isEqualTo(originalPrefix);
    assertThat(store.nextSourceOffset(0)).isEqualTo(1L);
    assertThat(count("unified_order_book_entries")).isEqualTo(1);
    assertThat(count("unified_source_inbox")).isEqualTo(1);
  }

  @Test
  void preservesFullBookWhenSixthPriceLevelIsNotVisible() throws Exception {
    for (int index = 0; index < 5; ++index) {
      assertThat(service.project(restedAt(index + 1, index, 110_000L - index), 0, index)
          .applied()).isTrue();
    }
    assertThat(service.project(restedAt(6, 5, 105_000), 0, 5).applied()).isFalse();
    assertThat(store.latestSnapshots().getFirst().getInstrumentSequence()).isEqualTo(5);
    assertThat(count("unified_order_book_entries")).isEqualTo(6);
    assertThat(store.nextSourceOffset(0)).isEqualTo(6);

    assertThat(service.project(cancelRested(7, 1, 6), 0, 6).applied()).isTrue();
    final var result = store.latestSnapshots().getFirst();
    assertThat(result.getInstrumentSequence()).isEqualTo(6);
    assertThat(result.getBidsList()).hasSize(5);
    assertThat(result.getBids(4).getPriceUnits()).isEqualTo(105_000L);
    assertThat(count("unified_order_book_entries")).isEqualTo(5);
  }

  @Test
  void serializesInitialWritesFromTwoDifferentLocalPartitions() throws Exception {
    final var first = rested(1, 0);
    final var second = onOtherPartition(rested(2, 0), 1, "2331");
    try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
      final var firstRun = pool.submit(() -> service.project(first, 0, 0));
      final var secondRun = pool.submit(() -> service.project(second, 1, 0));
      assertThat(firstRun.get(10, TimeUnit.SECONDS).applied()).isTrue();
      assertThat(secondRun.get(10, TimeUnit.SECONDS).applied()).isTrue();
    }
    assertThat(store.latestSnapshots()).hasSize(2);
    assertThat(store.nextSourceOffset(0)).isEqualTo(1);
    assertThat(store.nextSourceOffset(1)).isEqualTo(1);
    assertThat(count("unified_generation")).isEqualTo(1);
    assertThat(count("unified_source_inbox")).isEqualTo(2);
  }

  @Test
  void rejectsTradeWhenMakerBookPriceDisagreesWithExecution() throws Exception {
    service.project(rested(1, 0), 0, 0);
    assertThatThrownBy(() -> service.project(trade(2, 1, 99_999), 0, 1))
        .isInstanceOf(IllegalStateException.class);
    assertThat(store.nextSourceOffset(0)).isEqualTo(1);
    assertThat(count("unified_source_inbox")).isEqualTo(1);
    assertThat(count("unified_order_book_entries")).isEqualTo(1);
    assertThat(store.latestSnapshots().getFirst().getInstrumentSequence()).isEqualTo(1);
  }

  @Test
  void acceptsTradeMatchingTheDurableMakerPriceAndLeaves() throws Exception {
    service.project(rested(1, 0), 0, 0);
    assertThat(service.project(trade(2, 1, 100_000), 0, 1).applied()).isTrue();
    final var latest = store.latestSnapshots().getFirst();
    assertThat(latest.getInstrumentSequence()).isEqualTo(2);
    assertThat(latest.getHasLastTrade()).isTrue();
    assertThat(latest.getLastTradePriceUnits()).isEqualTo(100_000);
    assertThat(latest.getLastTradeQuantityShares()).isEqualTo(100);
    assertThat(latest.getBidsList()).isEmpty();
    assertThat(store.nextSourceOffset(0)).isEqualTo(2);
    assertThat(count("unified_order_book_entries")).isZero();
  }

  @Test
  void rejectsTerminalWhenClaimedLeavesDisagreeWithRestingBook() throws Exception {
    service.project(rested(1, 0), 0, 0);
    assertThatThrownBy(() -> service.project(cancelRested(2, 1, 1, 99), 0, 1))
        .isInstanceOf(IllegalStateException.class);
    assertThat(store.nextSourceOffset(0)).isEqualTo(1);
    assertThat(count("unified_source_inbox")).isEqualTo(1);
    assertThat(count("unified_order_book_entries")).isEqualTo(1);
    assertThat(store.latestSnapshots().getFirst().getInstrumentSequence()).isEqualTo(1);
  }

  @Test
  void cannotWriteStoreOutsidePostgresTransaction() throws Exception {
    final var source = rested(1, 0);
    assertThatThrownBy(() -> store.project(source, 0, 0, CLOCK.millis()))
        .isInstanceOf(IllegalStateException.class);
    assertThat(count("unified_generation")).isZero();
    assertThat(count("unified_source_inbox")).isZero();
  }

  private int count(String table) {
    return jdbc.queryForObject(
        "SELECT COUNT(*) FROM market_data_projection." + table, Integer.class);
  }

  private long nextOffset(int partition) {
    return jdbc.queryForObject(
        "SELECT expected_next_offset FROM market_data_projection.unified_partition_progress "
            + "WHERE partition_id = ?", Long.class, partition);
  }

  private UUID generation() {
    return jdbc.queryForObject(
        "SELECT generation_id FROM market_data_projection.unified_generation", UUID.class);
  }

  private FinalMatchingEventEnvelope rested(int command, long sourceOffset) throws Exception {
    return rested(command, sourceOffset, 100L);
  }

  private FinalMatchingEventEnvelope rested(int command, long sourceOffset, long leaves)
      throws Exception {
    return envelope(command, sourceOffset,
        MatchingEventType.MATCHING_EVENT_TYPE_ORDER_RESTED,
        MatchingEvent.newBuilder().setOrderRested(OrderRested.newBuilder()
            .setOrderId(orderId(command)).setAccountId(ACCOUNT)
            .setInstrument(instrument()).setSide(Side.SIDE_BUY)
            .setRestingPriceUnits(100_000).setLeavesQuantityShares(leaves)));
  }

  private FinalMatchingEventEnvelope restedAt(int command, long sourceOffset, long price)
      throws Exception {
    return envelope(command, sourceOffset,
        MatchingEventType.MATCHING_EVENT_TYPE_ORDER_RESTED,
        MatchingEvent.newBuilder().setOrderRested(OrderRested.newBuilder()
            .setOrderId(orderId(command)).setAccountId(ACCOUNT)
            .setInstrument(instrument()).setSide(Side.SIDE_BUY)
            .setRestingPriceUnits(price).setLeavesQuantityShares(100)));
  }

  private FinalMatchingEventEnvelope cancelRested(
      int command, int originalOrder, long sourceOffset) throws Exception {
    return cancelRested(command, originalOrder, sourceOffset, 100);
  }

  private FinalMatchingEventEnvelope cancelRested(
      int command, int originalOrder, long sourceOffset, long leaves) throws Exception {
    return envelope(command, sourceOffset,
        MatchingEventType.MATCHING_EVENT_TYPE_ORDER_CANCELLED,
        MatchingEvent.newBuilder().setOrderCancelled(OrderTerminal.newBuilder()
            .setOrderId(orderId(originalOrder)).setAccountId(ACCOUNT)
            .setInstrument(instrument()).setSide(Side.SIDE_BUY)
            .setLeavesQuantityShares(leaves)
            .setReason(CancellationReason.CANCELLATION_REASON_USER_REQUEST)));
  }

  private FinalMatchingEventEnvelope trade(int command, long sourceOffset, long price)
      throws Exception {
    return envelope(command, sourceOffset,
        MatchingEventType.MATCHING_EVENT_TYPE_TRADE_EXECUTED,
        MatchingEvent.newBuilder().setTradeExecuted(TradeExecuted.newBuilder()
            .setTradeId(ByteString.copyFrom(MatchingEventIdentityV1.tradeId(
                SESSION, 0, UUID.fromString(commandId(command)), 0)))
            .setMatchIndex(0)
            .setInstrument(instrument())
            .setAggressorSide(Side.SIDE_SELL)
            .setQuantityShares(100)
            .setPriceUnits(price)
            .setMaker(filledLeg(orderId(1), Side.SIDE_BUY, price))
            .setTaker(filledLeg(orderId(command), Side.SIDE_SELL, price))));
  }

  private TradeLeg filledLeg(String order, Side side, long price) {
    return TradeLeg.newBuilder()
        .setOrderId(order).setAccountId(ACCOUNT).setSide(side)
        .setCumulativeQuantityShares(100).setLeavesQuantityShares(0)
        .setAveragePriceUnits(price)
        .setResultingState(TradeLegState.TRADE_LEG_STATE_FILLED).build();
  }

  private FinalMatchingEventEnvelope onOtherPartition(
      FinalMatchingEventEnvelope original, int partition, String symbol) throws Exception {
    final MatchingEvent event = original.event();
    return FinalMatchingEventEnvelope.parse(event.toBuilder()
        .setPartitionId(partition)
        .setEventId(ByteString.copyFrom(MatchingEventIdentityV1.eventId(
            event.getTradingSessionId(),
            partition,
            UUID.fromString(event.getSourceCommandId()),
            event.getOutputIndex())))
        .setOrderRested(event.getOrderRested().toBuilder().setInstrument(
            VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol(symbol)))
        .build().toByteArray());
  }

  private FinalMatchingEventEnvelope noOpCancellation(int command, long sourceOffset)
      throws Exception {
    return envelope(command, sourceOffset,
        MatchingEventType.MATCHING_EVENT_TYPE_ORDER_CANCELLED,
        MatchingEvent.newBuilder().setOrderCancelled(OrderTerminal.newBuilder()
            .setOrderId(orderId(command)).setAccountId(ACCOUNT)
            .setInstrument(instrument()).setSide(Side.SIDE_BUY)
            .setLeavesQuantityShares(100)
            .setReason(CancellationReason.CANCELLATION_REASON_FOK_NOT_FILLED)));
  }

  private FinalMatchingEventEnvelope envelope(
      int command, long sourceOffset, MatchingEventType type, MatchingEvent.Builder builder)
      throws Exception {
    final String commandId = commandId(command);
    return FinalMatchingEventEnvelope.parse(builder
        .setSchemaVersion(1).setIdentityVersion(1)
        .setEventId(ByteString.copyFrom(
            MatchingEventIdentityV1.eventId(SESSION, 0, UUID.fromString(commandId), 0)))
        .setTradingSessionId(SESSION).setPartitionId(0)
        .setSourceCommandId(commandId).setSourceInputOffset(sourceOffset)
        .setOutputIndex(0).setRoutingAlgorithmVersion(ROUTING)
        .setArtifactIdentity(ArtifactIdentity.newBuilder()
            .setTradingDay("2026-08-11").setContentSha256(ARTIFACT_SHA))
        .setEventType(type).build().toByteArray());
  }

  private VenueInstrument instrument() {
    return VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2330").build();
  }

  private String commandId(int number) {
    return "0198a001-0000-7000-8000-%012d".formatted(number);
  }

  private String orderId(int number) {
    return "0198a001-0000-7000-8001-%012d".formatted(number);
  }
}
