package com.simplematch.marketdata.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventKey;
import com.simplematch.marketdata.store.JdbcSourceLedger.Generation;
import com.simplematch.proto.v1.ArtifactIdentity;
import com.simplematch.proto.v1.CancellationReason;
import com.simplematch.proto.v1.Side;
import com.simplematch.proto.v1.VenueInstrument;
import com.simplematch.proto.v1.matching.MatchingEvent;
import com.simplematch.proto.v1.matching.MatchingEventType;
import com.simplematch.proto.v1.matching.OrderRested;
import com.simplematch.proto.v1.matching.OrderTerminal;
import com.simplematch.proto.v1.matching.TradeExecuted;
import com.simplematch.proto.v1.matching.TradeLeg;
import com.simplematch.proto.v1.matching.TradeLegState;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.sql.DataSource;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;

/** Real PostgreSQL 18.4 evidence for one validated resting event and its complete Book view. */
class BookProjectionServiceTest {
  private static final String SESSION = "2026-12-01-regular";
  private static final String ORDER_ID = "0198a001-0000-7000-8001-000000000001";
  private static final String ACCOUNT_ID = "0198a001-0000-7000-8000-0000000000aa";
  private static final String COMMAND_ID = "0198a001-0000-7000-8000-000000000001";
  private static final long OBSERVED_AT = 1_700_000_000_123L;
  private static final int PARTITION = 3;
  private static final long SOURCE_INPUT_OFFSET = 73L;

  private DataSource database;
  private JdbcTemplate jdbc;
  private Generation generation;
  private BookProjectionService application;

  @BeforeEach
  void freshV1WithPinnedVerifiedGeneration() throws Exception {
    database = PostgresTestDatabase.create("market-data-service");
    jdbc = new JdbcTemplate(database);

    Flyway.configure().dataSource(database).schemas("market_data")
        .defaultSchema("market_data")
        .locations("classpath:db/migration/market-data-service")
        .createSchemas(false).load().migrate();
    generation = new Generation(UUID.randomUUID(), SESSION, LocalDate.of(2026, 12, 1),
        "a".repeat(64), "stable-least-loaded-v1", 5);
    try (var transaction = transaction()) {
      new JdbcSourceLedger().pin(transaction,
          new VerifiedSourceBoundary(
              generation,
              "sha256:" + "b".repeat(64),
              new VerifiedSourceBoundary.TopicInstances(Uuid.randomUuid(), Uuid.randomUuid()),
              new VerifiedSourceBoundary.OpenBarrierProof(new long[5], new byte[32])));
      transaction.commit();
    }
    application = new BookProjectionService();
  }

  @Nested
  class BookMutationContract {
    @Test
    void validatedRestingEventCommitsLedgerBookAndCompleteTopFiveTogether() throws Exception {
      final MatchingEvent event = rested(COMMAND_ID, ORDER_ID, 100, 105_000);
      final byte[] raw = event.toByteArray();
      final var wrongKey = new ConsumerRecord<>("matching.events", PARTITION, 0, OBSERVED_AT,
          TimestampType.CREATE_TIME, 32, raw.length, new byte[32], raw,
          new RecordHeaders(), Optional.empty());
      assertThatThrownBy(() -> application.validate(wrongKey, generation))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("Kafka key");
      assertThatThrownBy(() -> application.validate(
          MatchingEventTestHarness.kafkaRecord(PARTITION - 1, 0, OBSERVED_AT, event), generation))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("Kafka partition");
      assertThatThrownBy(() -> application.validate(
          MatchingEventTestHarness.kafkaRecord(PARTITION, 0, OBSERVED_AT, event),
          new Generation(UUID.randomUUID(), SESSION, generation.artifactDay(),
              generation.artifactSha256(), "wrong-routing", 5)))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("unpinned");
      final var source = application.validate(
          MatchingEventTestHarness.kafkaRecord(PARTITION, 0, OBSERVED_AT, event), generation);

      final BookProjectionService.ApplyResult result;
      try (var transaction = transaction()) {
        result = application.apply(transaction, source);
        transaction.commit();
      }

      assertThat(result.outcome()).isEqualTo(JdbcSourceLedger.Outcome.APPENDED);
      assertThat(result.visibleSnapshot()).isPresent();
      final var snapshot = result.visibleSnapshot().orElseThrow();
      assertThat(snapshot.eventId()).matches("[0-9a-f]{64}");
      assertThat(snapshot.sourceMatchingEventId()).matches("[0-9a-f]{40}");
      assertThat(snapshot.sourceMatchingEventId()).isEqualTo(
          HexFormat.of().formatHex(event.getEventId().toByteArray()));
      assertThat(snapshot.tradingSessionId()).isEqualTo(SESSION);
      assertThat(snapshot.instrument().venueMic()).isEqualTo("XTAI");
      assertThat(snapshot.instrument().symbol()).isEqualTo("2330");
      assertThat(snapshot.instrumentSequence()).isEqualTo(1);
      assertThat(snapshot.sourcePartitionId()).isEqualTo(PARTITION);
      assertThat(snapshot.sourceKafkaOffset()).isZero();
      assertThat(snapshot.generatedAtUnixMs()).isEqualTo(OBSERVED_AT);
      assertThat(snapshot.lastTrade()).isEmpty();
      assertThat(snapshot.asks()).isEmpty();
      assertThat(snapshot.bids()).hasSize(1);
      assertThat(snapshot.bids().getFirst().priceUnits()).isEqualTo(105_000);
      assertThat(snapshot.bids().getFirst().quantityShares()).isEqualTo(100);

      assertThat(count("market_data_source_inbox")).isEqualTo(1);
      assertThat(count("market_data_order_book_entries")).isEqualTo(1);
      assertThat(count("market_data_instrument_latest")).isEqualTo(1);
      assertThat(jdbc.queryForObject(
          "SELECT source_input_offset FROM market_data.market_data_source_inbox "
              + "WHERE partition_id=3 AND offset_value=0", Long.class))
          .isEqualTo(SOURCE_INPUT_OFFSET);
      assertThat(jdbc.queryForObject(
          "SELECT leaves_quantity_shares FROM market_data.market_data_order_book_entries "
              + "WHERE order_id=?", Long.class, UUID.fromString(ORDER_ID))).isEqualTo(100L);
      final byte[] durable = jdbc.queryForObject(
          "SELECT snapshot_payload FROM market_data.market_data_instrument_latest "
              + "WHERE venue_mic='XTAI' AND symbol='2330'", byte[].class);
      assertThat(ProtobufBookSnapshotCodec.parseBytes(durable)).isEqualTo(snapshot);
      assertThat(jdbc.queryForObject(
          "SELECT generation_id FROM market_data.market_data_instrument_latest "
              + "WHERE venue_mic='XTAI' AND symbol='2330'", UUID.class)).isEqualTo(generation.id());
      try (var transaction = transaction()) {
        assertThat(new JdbcSourceLedger().verifyCheckpoint(transaction, PARTITION)
            .expectedNextOffset()).isEqualTo(1L);
        transaction.commit();
      }
    }

    @Test
    void sixthRestingLevelChangesTotalsAndIsPromotedAfterCancellation()
        throws Exception {
      final String bestOrder = UUID.randomUUID().toString();
      for (int index = 0; index < 6; index++) {
        final var event = rested(
            UUID.randomUUID().toString(), index == 0 ? bestOrder : UUID.randomUUID().toString(),
            100, 110_000L - index);
        final var result = applyRested(event, index);
        assertThat(result.outcome()).isEqualTo(JdbcSourceLedger.Outcome.APPENDED);
        final var snapshot = result.visibleSnapshot().orElseThrow();
        assertThat(snapshot.instrumentSequence()).isEqualTo(index + 1L);
        assertThat(snapshot.bids()).hasSize(Math.min(index + 1, 5));
        assertThat(snapshot.totalBidQuantityShares()).isEqualTo((index + 1L) * 100);
        assertThat(snapshot.totalBidOrderCount()).isEqualTo(index + 1L);
        assertThat(snapshot.totalAskQuantityShares()).isZero();
        assertThat(snapshot.totalAskOrderCount()).isZero();
      }
      assertThat(count("market_data_order_book_entries")).isEqualTo(6);
      assertThat(count("market_data_source_inbox")).isEqualTo(6);
      final var lastVisible = latest();
      assertThat(lastVisible.instrumentSequence()).isEqualTo(6L);
      assertThat(lastVisible.sourceKafkaOffset()).isEqualTo(5L);
      assertThat(lastVisible.bids()).hasSize(5);
      assertThat(lastVisible.bids().get(0).priceUnits()).isEqualTo(110_000);
      assertThat(lastVisible.bids().get(4).priceUnits()).isEqualTo(109_996);

      final var ask = restedAsk(
          UUID.randomUUID().toString(), UUID.randomUUID().toString(), 35, 110_010);
      final var askResult = applyRested(ask, 6);
      assertThat(askResult.visibleSnapshot()).isPresent();
      final var complete = askResult.visibleSnapshot().orElseThrow();
      assertThat(complete.instrumentSequence()).isEqualTo(7);
      assertThat(complete.bids()).hasSize(5);
      assertThat(complete.asks()).hasSize(1);
      assertThat(complete.asks().getFirst().priceUnits()).isEqualTo(110_010);
      assertThat(complete.asks().getFirst().quantityShares()).isEqualTo(35);
      assertThat(complete.asks().getFirst().orderCount()).isEqualTo(1);
      assertThat(complete.totalAskQuantityShares()).isEqualTo(35);
      assertThat(complete.totalAskOrderCount()).isEqualTo(1);
      assertThat(latest()).isEqualTo(complete);

      final var samePrice = rested(
          UUID.randomUUID().toString(), UUID.randomUUID().toString(),
          25, 110_000);
      final var aggregate = applyRested(samePrice, 7).visibleSnapshot().orElseThrow();
      assertThat(aggregate.instrumentSequence()).isEqualTo(8);
      assertThat(aggregate.bids().getFirst().quantityShares()).isEqualTo(125);
      assertThat(aggregate.bids().getFirst().orderCount()).isEqualTo(2);
      assertThat(aggregate.totalBidQuantityShares()).isEqualTo(625);
      assertThat(aggregate.totalBidOrderCount()).isEqualTo(7);
      assertThat(aggregate.bids()).hasSize(5);
      assertThat(aggregate.asks()).hasSize(1);
      assertThat(count("market_data_order_book_entries")).isEqualTo(8);
      assertThat(latest()).isEqualTo(aggregate);
      final var cancelled = cancelEvent(
          CancellationReason.CANCELLATION_REASON_USER_REQUEST, bestOrder, ACCOUNT_ID, 100);
      final var reduced = applyRested(cancelled, 8).visibleSnapshot().orElseThrow();
      assertThat(reduced.bids().getFirst().quantityShares()).isEqualTo(25);
      assertThat(reduced.bids().getFirst().orderCount()).isEqualTo(1);
      final var expired = expireEvent(
          samePrice.getOrderRested().getOrderId(), ACCOUNT_ID, 25);
      final var promoted = applyRested(expired, 9).visibleSnapshot().orElseThrow();
      assertThat(promoted.bids().get(4).priceUnits()).isEqualTo(109_995);
      assertThat(promoted.totalBidQuantityShares()).isEqualTo(500);
      assertThat(promoted.totalBidOrderCount()).isEqualTo(5);
      assertThat(latest()).isEqualTo(promoted);
      final var deeper = rested(
          UUID.randomUUID().toString(), UUID.randomUUID().toString(), 20, 109_994);
      final var added = applyRested(deeper, 10).visibleSnapshot().orElseThrow();
      assertThat(added.bids()).isEqualTo(promoted.bids());
      assertThat(added.totalBidQuantityShares()).isEqualTo(520);
      assertThat(added.totalBidOrderCount()).isEqualTo(6);
      final var deepCancel = cancelEvent(
          CancellationReason.CANCELLATION_REASON_USER_REQUEST,
          deeper.getOrderRested().getOrderId(), ACCOUNT_ID, 20);
      final var removed = applyRested(deepCancel, 11).visibleSnapshot().orElseThrow();
      assertThat(removed.bids()).isEqualTo(promoted.bids());
      assertThat(removed.instrumentSequence()).isEqualTo(promoted.instrumentSequence() + 2);
      assertThat(removed.totalBidQuantityShares()).isEqualTo(500);
      assertThat(removed.totalBidOrderCount()).isEqualTo(5);
      assertThat(latest()).isEqualTo(removed);
      try (var transaction = transaction()) {
        assertThat(new JdbcSourceLedger().verifyCheckpoint(transaction, PARTITION)
            .expectedNextOffset()).isEqualTo(12);
        transaction.commit();
      }
    }

    @Test
    void rejectedBookInsertRollsBackSourceAndBothReplaysNeverReapply() throws Exception {
      final MatchingEvent event = rested(COMMAND_ID, ORDER_ID, 100, 105_000);
      final var original = application.validate(
          MatchingEventTestHarness.kafkaRecord(PARTITION, 0, OBSERVED_AT, event), generation);
      // Inject a real Book write failure *after* ledger.append has inserted its Inbox.
      jdbc.execute("ALTER TABLE market_data.market_data_order_book_entries "
          + "ADD CONSTRAINT reject_valid_order CHECK (order_id <> '" + ORDER_ID + "'::uuid)");
      try (var transaction = transaction()) {
        assertThatThrownBy(() -> application.apply(transaction, original))
            .isInstanceOf(DataAccessException.class)
            .rootCause()
            .isInstanceOf(SQLException.class)
            .extracting(failure -> ((SQLException) failure).getSQLState())
            .isEqualTo("23514");
        transaction.rollback();
      }
      assertThat(count("market_data_source_inbox")).isZero();
      assertThat(count("market_data_order_book_entries")).isZero();
      assertThat(count("market_data_instrument_latest")).isZero();
      assertThat(jdbc.queryForObject(
          "SELECT expected_next_offset FROM market_data.market_data_partition_progress "
              + "WHERE partition_id=3", Long.class)).isZero();

      jdbc.execute("ALTER TABLE market_data.market_data_order_book_entries "
          + "DROP CONSTRAINT reject_valid_order");
      try (var transaction = transaction()) {
        assertThat(application.apply(transaction, original).outcome())
            .isEqualTo(JdbcSourceLedger.Outcome.APPENDED);
        transaction.commit();
      }
      final byte[] beforeReplay = jdbc.queryForObject(
          "SELECT snapshot_payload FROM market_data.market_data_instrument_latest",
          byte[].class);
      try (var transaction = transaction()) {
        final var physicalReplay = application.apply(transaction, original);
        assertThat(physicalReplay.outcome())
            .isEqualTo(JdbcSourceLedger.Outcome.PHYSICAL_REPLAY);
        assertThat(physicalReplay.visibleSnapshot()).isEmpty();
        transaction.commit();
      }
      final var businessReplay = application.validate(
          MatchingEventTestHarness.kafkaRecord(PARTITION, 1, OBSERVED_AT + 1, event), generation);
      try (var transaction = transaction()) {
        final var result = application.apply(transaction, businessReplay);
        assertThat(result.outcome()).isEqualTo(JdbcSourceLedger.Outcome.BUSINESS_REPLAY);
        assertThat(result.visibleSnapshot()).isEmpty();
        transaction.commit();
      }
      assertThat(count("market_data_source_inbox")).isEqualTo(2);
      assertThat(count("market_data_order_book_entries")).isEqualTo(1);
      assertThat(count("market_data_instrument_latest")).isEqualTo(1);
      assertThat(jdbc.queryForObject(
          "SELECT snapshot_payload FROM market_data.market_data_instrument_latest",
          byte[].class)).isEqualTo(beforeReplay);
      try (var transaction = transaction()) {
        assertThat(new JdbcSourceLedger().verifyCheckpoint(transaction, PARTITION)
            .expectedNextOffset()).isEqualTo(2L);
        transaction.commit();
      }
    }

    @Test
    void tradesReduceThenRemoveMakerAndPersistLastTradeExactlyOnce() throws Exception {
      applyRested(rested(COMMAND_ID, ORDER_ID, 100, 105_000), 0);
      final var partial = trade(ACCOUNT_ID, 40, 60);
      final var snapshot = applyRested(partial, 1).visibleSnapshot().orElseThrow();
      assertThat(snapshot.instrumentSequence()).isEqualTo(2L);
      assertThat(snapshot.bids().getFirst().quantityShares()).isEqualTo(60);
      assertThat(snapshot.bids().getFirst().orderCount()).isEqualTo(1);
      assertThat(snapshot.totalBidQuantityShares()).isEqualTo(60);
      assertThat(snapshot.totalBidOrderCount()).isEqualTo(1);
      assertThat(snapshot.lastTrade()).isPresent();
      assertThat(snapshot.lastTrade().orElseThrow().priceUnits()).isEqualTo(105_000);
      assertThat(snapshot.lastTrade().orElseThrow().quantityShares()).isEqualTo(40);
      assertThat(latest()).isEqualTo(snapshot);
      assertThat(applyRested(partial, 1).outcome())
          .isEqualTo(JdbcSourceLedger.Outcome.PHYSICAL_REPLAY);
      assertThat(applyRested(partial, 2).outcome())
          .isEqualTo(JdbcSourceLedger.Outcome.BUSINESS_REPLAY);
      assertThat(latest()).isEqualTo(snapshot);
      final var filled = applyRested(trade(ACCOUNT_ID, 60, 0), 3)
          .visibleSnapshot().orElseThrow();
      assertThat(filled.instrumentSequence()).isEqualTo(3);
      assertThat(filled.bids()).isEmpty();
      assertThat(filled.totalBidQuantityShares()).isZero();
      assertThat(filled.totalBidOrderCount()).isZero();
      assertThat(filled.lastTrade().orElseThrow().quantityShares()).isEqualTo(60);
      assertThat(count("market_data_order_book_entries")).isZero();
      assertThat(count("market_data_source_inbox")).isEqualTo(4);
      assertThat(latest()).isEqualTo(filled);
      try (var transaction = transaction()) {
        assertThat(new JdbcSourceLedger().verifyCheckpoint(transaction, PARTITION)
            .expectedNextOffset()).isEqualTo(4);
        transaction.commit();
      }
    }

    @Test
    void inconsistentMakerAndLateSnapshotFailureRollBackTheEntireTrade() throws Exception {
      final var before = applyRested(rested(COMMAND_ID, ORDER_ID, 100, 105_000), 0)
          .visibleSnapshot().orElseThrow();
      final var wrongOwner = trade(UUID.randomUUID().toString(), 40, 60);
      final var wrongQuantity = trade(ACCOUNT_ID, 40, 59);
      final var correctShape = trade(ACCOUNT_ID, 40, 60);
      final var wrongPrice = correctShape.toBuilder().setTradeExecuted(
          correctShape.getTradeExecuted().toBuilder().setPriceUnits(105_001)).build();
      for (var invalid : List.of(wrongOwner, wrongQuantity, wrongPrice)) {
        final var source = application.validate(
            MatchingEventTestHarness.kafkaRecord(PARTITION, 1, OBSERVED_AT + 1, invalid),
            generation);
        try (var transaction = transaction()) {
          assertThatThrownBy(() -> application.apply(transaction, source))
              .isInstanceOf(IllegalStateException.class);
          transaction.rollback();
        }
        assertThat(latest()).isEqualTo(before);
        assertThat(count("market_data_source_inbox")).isEqualTo(1);
      }
      final var valid = trade(ACCOUNT_ID, 40, 60);
      final var source = application.validate(
          MatchingEventTestHarness.kafkaRecord(PARTITION, 1, OBSERVED_AT + 1, valid), generation);
      jdbc.execute("ALTER TABLE market_data.market_data_instrument_latest "
          + "ADD CONSTRAINT reject_trade_snapshot CHECK (instrument_sequence = 1)");
      try (var transaction = transaction()) {
        assertThatThrownBy(() -> application.apply(transaction, source))
            .isInstanceOf(DataAccessException.class)
            .rootCause()
            .isInstanceOf(SQLException.class)
            .extracting(failure -> ((SQLException) failure).getSQLState())
            .isEqualTo("23514");
        transaction.rollback();
      }
      assertThat(latest()).isEqualTo(before);
      assertThat(count("market_data_source_inbox")).isEqualTo(1);
      assertThat(jdbc.queryForObject(
          "SELECT leaves_quantity_shares FROM market_data.market_data_order_book_entries",
          Long.class)).isEqualTo(100);
      try (var transaction = transaction()) {
        assertThat(new JdbcSourceLedger().verifyCheckpoint(transaction, PARTITION)
            .expectedNextOffset()).isEqualTo(1);
        transaction.commit();
      }
      jdbc.execute("ALTER TABLE market_data.market_data_instrument_latest "
          + "DROP CONSTRAINT reject_trade_snapshot");
      assertThat(applyRested(valid, 1).visibleSnapshot().orElseThrow()
          .bids().getFirst().quantityShares()).isEqualTo(60);
    }

    @Test
    void aggregateOverflowRejectsSecondRestingOrderWithoutAdvancingProgress() throws Exception {
      final var first = rested(COMMAND_ID, ORDER_ID, Long.MAX_VALUE, 105_000);
      final var before = applyRested(first, 0).visibleSnapshot().orElseThrow();
      assertThat(before.bids().getFirst().quantityShares()).isEqualTo(Long.MAX_VALUE);
      final var second = rested(UUID.randomUUID().toString(), UUID.randomUUID().toString(),
          1, 104_999);
      final var source = application.validate(
          MatchingEventTestHarness.kafkaRecord(PARTITION, 1, OBSERVED_AT + 1, second), generation);
      try (var transaction = transaction()) {
        assertThatThrownBy(() -> application.apply(transaction, source))
            .isInstanceOf(ArithmeticException.class);
        transaction.rollback();
      }
      assertThat(latest()).isEqualTo(before);
      assertThat(count("market_data_order_book_entries")).isEqualTo(1);
      assertThat(count("market_data_source_inbox")).isEqualTo(1);
      try (var transaction = transaction()) {
        assertThat(new JdbcSourceLedger().verifyCheckpoint(transaction, PARTITION)
            .expectedNextOffset()).isEqualTo(1);
        transaction.commit();
      }
    }

    @Test
    void retainedKafkaCreateTimeProducesIdenticalSnapshotOnFreshReconstruction()
        throws Exception {
      final var event = rested(COMMAND_ID, ORDER_ID, 100, 105_000);
      final var record = new ConsumerRecord<>(
          "matching.events", PARTITION, 0L, OBSERVED_AT, TimestampType.CREATE_TIME,
          32, event.getSerializedSize(), event.getEventId().toByteArray(),
          event.toByteArray(), new RecordHeaders(), Optional.empty());
      final var source = application.validate(record, generation);
      try (var transaction = transaction()) {
        application.apply(transaction, source);
        transaction.commit();
      }
      final byte[] first = ProtobufBookSnapshotCodec.toBytes(latest());
      final var reconstructed = PostgresTestDatabase.create("market-data-service");
      final var fresh = new JdbcTemplate(reconstructed);

      Flyway.configure().dataSource(reconstructed).schemas("market_data")
          .defaultSchema("market_data")
          .locations("classpath:db/migration/market-data-service")
          .createSchemas(false).load().migrate();
      try (var connection = reconstructed.getConnection()) {
        connection.setAutoCommit(false);
        new JdbcSourceLedger().pin(connection,
            new VerifiedSourceBoundary(
                generation,
                "sha256:" + "b".repeat(64),
                new VerifiedSourceBoundary.TopicInstances(Uuid.randomUuid(), Uuid.randomUuid()),
                new VerifiedSourceBoundary.OpenBarrierProof(new long[5], new byte[32])));
        connection.commit();
      }
      try (var connection = reconstructed.getConnection()) {
        connection.setAutoCommit(false);
        application.apply(connection, application.validate(record, generation));
        connection.commit();
      }
      assertThat(fresh.queryForObject(
          "SELECT snapshot_payload FROM market_data.market_data_instrument_latest",
          byte[].class)).isEqualTo(first);
      assertThatThrownBy(() -> application.validate(new ConsumerRecord<>("matching.events", PARTITION, 1,
          event.getEventId().toByteArray(), event.toByteArray()), generation))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("CreateTime");
    }
  }

  @Nested
  class TerminalEventContract {
    @Test
    void userCancelAndSessionExpiryRemoveOnlyMatchingDurableBookOrders() throws Exception {
      applyRested(rested(COMMAND_ID, ORDER_ID, 100, 105_000), 0);
      final var cancelled = cancelEvent(
          CancellationReason.CANCELLATION_REASON_USER_REQUEST, ORDER_ID, ACCOUNT_ID, 100);
      final var afterCancel = applyRested(cancelled, 1).visibleSnapshot().orElseThrow();
      assertThat(afterCancel.instrumentSequence()).isEqualTo(2);
      assertThat(afterCancel.bids()).isEmpty();
      assertThat(afterCancel.lastTrade()).isEmpty();
      assertThat(count("market_data_order_book_entries")).isZero();
      assertThat(applyRested(cancelled, 1).outcome())
          .isEqualTo(JdbcSourceLedger.Outcome.PHYSICAL_REPLAY);
      assertThat(applyRested(cancelled, 2).outcome())
          .isEqualTo(JdbcSourceLedger.Outcome.BUSINESS_REPLAY);

      final var order = UUID.randomUUID().toString();
      applyRested(rested(UUID.randomUUID().toString(), order, 75, 106_000), 3);
      final var expired = expireEvent(order, ACCOUNT_ID, 75);
      final var afterExpiry = applyRested(expired, 4).visibleSnapshot().orElseThrow();
      assertThat(afterExpiry.bids()).isEmpty();
      assertThat(afterExpiry.instrumentSequence()).isEqualTo(4);
      assertThat(count("market_data_order_book_entries")).isZero();
      assertThat(count("market_data_source_inbox")).isEqualTo(5);
      assertThat(latest()).isEqualTo(afterExpiry);
    }

    @Test
    void iocAndFokTerminalsAdvanceSourceButNeverMutateUnrestedTakerBook()
        throws Exception {
      final var original = applyRested(rested(COMMAND_ID, ORDER_ID, 100, 105_000), 0)
          .visibleSnapshot().orElseThrow();
      final var ioc = cancelEvent(
          CancellationReason.CANCELLATION_REASON_IOC_REMAINDER,
          UUID.randomUUID().toString(), UUID.randomUUID().toString(), 50);
      final var fok = cancelEvent(
          CancellationReason.CANCELLATION_REASON_FOK_NOT_FILLED,
          UUID.randomUUID().toString(), UUID.randomUUID().toString(), 80);
      assertThat(applyRested(ioc, 1).visibleSnapshot()).isEmpty();
      assertThat(applyRested(fok, 2).visibleSnapshot()).isEmpty();
      assertThat(latest()).isEqualTo(original);
      assertThat(count("market_data_order_book_entries")).isEqualTo(1);
      assertThat(count("market_data_source_inbox")).isEqualTo(3);
      try (var transaction = transaction()) {
        assertThat(new JdbcSourceLedger().verifyCheckpoint(transaction, PARTITION)
            .expectedNextOffset()).isEqualTo(3);
        transaction.commit();
      }
    }

    @Test
    void invalidTerminalOwnershipOrQuantityCannotCommitSourceProgress()
        throws Exception {
      final var before = applyRested(rested(COMMAND_ID, ORDER_ID, 100, 105_000), 0)
          .visibleSnapshot().orElseThrow();
      final var wrongAccount = cancelEvent(
          CancellationReason.CANCELLATION_REASON_USER_REQUEST,
          ORDER_ID, UUID.randomUUID().toString(), 100);
      final var wrongLeaves = expireEvent(ORDER_ID, ACCOUNT_ID, 99);
      final var absent = cancelEvent(
          CancellationReason.CANCELLATION_REASON_USER_REQUEST,
          UUID.randomUUID().toString(), ACCOUNT_ID, 100);
      for (var invalid : List.of(wrongAccount, wrongLeaves, absent)) {
        final var source = application.validate(
            MatchingEventTestHarness.kafkaRecord(PARTITION, 1, OBSERVED_AT + 1, invalid),
            generation);
        try (var transaction = transaction()) {
          assertThatThrownBy(() -> application.apply(transaction, source))
              .isInstanceOf(IllegalStateException.class);
          transaction.rollback();
        }
        assertThat(latest()).isEqualTo(before);
        assertThat(count("market_data_source_inbox")).isEqualTo(1);
      }
    }
  }

  private MatchingEvent cancelEvent(
      CancellationReason reason, String orderId, String accountId, long leaves) {
    final var payload = terminalPayload(reason, orderId, accountId, leaves);
    return rested(UUID.randomUUID().toString(), ORDER_ID, 100, 105_000).toBuilder()
        .setEventType(MatchingEventType.MATCHING_EVENT_TYPE_ORDER_CANCELLED)
        .setOrderCancelled(payload)
        .build();
  }

  private MatchingEvent expireEvent(String orderId, String accountId, long leaves) {
    final var payload = terminalPayload(
        CancellationReason.CANCELLATION_REASON_SESSION_EXPIRED, orderId, accountId, leaves);
    return rested(UUID.randomUUID().toString(), ORDER_ID, 100, 105_000).toBuilder()
        .setEventType(MatchingEventType.MATCHING_EVENT_TYPE_ORDER_EXPIRED)
        .setOrderExpired(payload)
        .build();
  }

  private static OrderTerminal terminalPayload(
      CancellationReason reason, String orderId, String accountId, long leaves) {
    return OrderTerminal.newBuilder().setOrderId(orderId).setAccountId(accountId)
        .setInstrument(VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2330"))
        .setSide(Side.SIDE_BUY).setLeavesQuantityShares(leaves).setReason(reason).build();
  }

  @Nested
  class SourceDeliveryContract {
    @Test
    void sourceDeliveryAcknowledgesOnlyCommittedBookAndReplaysAfterAckFailure()
        throws Exception {
      final var event = rested(COMMAND_ID, ORDER_ID, 100, 105_000);
      final var record = originalKafkaRecord(event, 0);
      final var delivery = new SourceDeliveryCoordinator(
          new DataSourceTransactionManager(database), generation, application);
      final var committedAtAck = new AtomicBoolean();
      final var committed = delivery.deliver(record, () -> {
        committedAtAck.set(count("market_data_source_inbox") == 1
            && count("market_data_order_book_entries") == 1
            && count("market_data_instrument_latest") == 1);
      });
      assertThat(committed.outcome()).isEqualTo(JdbcSourceLedger.Outcome.APPENDED);
      assertThat(committedAtAck).isTrue();

      assertThatThrownBy(() -> delivery.deliver(originalKafkaRecord(event, 0), () -> {
        throw new IllegalStateException("Injected Kafka ACK failure after durable commit");
      })).isInstanceOf(IllegalStateException.class).hasMessageContaining("ACK failure");
      assertThat(count("market_data_source_inbox")).isEqualTo(1);
      assertThat(count("market_data_order_book_entries")).isEqualTo(1);

      final var replayed = new AtomicBoolean();
      final var replay = delivery.deliver(record, () -> replayed.set(true));
      assertThat(replay.outcome()).isEqualTo(JdbcSourceLedger.Outcome.PHYSICAL_REPLAY);
      assertThat(replay.visibleSnapshot()).isEmpty();
      assertThat(replayed).isTrue();
      assertThat(count("market_data_source_inbox")).isEqualTo(1);
    }

    @Test
    void committedSnapshotIsAttemptedBeforeKafkaAckAndFailedFanoutCannotPreventAck()
        throws Exception {
      final var delivery = new SourceDeliveryCoordinator(
          new DataSourceTransactionManager(database), generation, application);
      final var calls = new ArrayList<String>();
      final var first = originalKafkaRecord(rested(COMMAND_ID, ORDER_ID, 100, 105_000), 0);
      final var result = delivery.deliver(first, snapshot -> {
        assertThat(count("market_data_source_inbox")).isEqualTo(1);
        assertThat(count("market_data_instrument_latest")).isEqualTo(1);
        assertThat(snapshot.instrumentSequence()).isEqualTo(1);
        calls.add("publish");
      }, () -> calls.add("ack"));
      assertThat(result.outcome()).isEqualTo(JdbcSourceLedger.Outcome.APPENDED);
      assertThat(calls).containsExactly("publish", "ack");

      final var second = originalKafkaRecord(rested(
          UUID.randomUUID().toString(), UUID.randomUUID().toString(), 100, 105_000), 1);
      final var acknowledged = new AtomicBoolean();
      assertThatThrownBy(() -> delivery.deliver(second, snapshot -> {
        assertThat(count("market_data_source_inbox")).isEqualTo(2);
        throw new IllegalStateException("Injected public stream publication failure");
      }, () -> acknowledged.set(true))).isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("publication failure");
      assertThat(acknowledged).isTrue();
      assertThat(count("market_data_source_inbox")).isEqualTo(2);
      assertThat(count("market_data_order_book_entries")).isEqualTo(2);
      assertThat(latest().instrumentSequence()).isEqualTo(2);
    }

    @Test
    void simultaneousPublicationAndKafkaAckFailuresPreservePrimaryFailureAndDurableBook()
        throws Exception {
      final var record = originalKafkaRecord(rested(COMMAND_ID, ORDER_ID, 100, 105_000), 0);
      final var delivery = new SourceDeliveryCoordinator(
          new DataSourceTransactionManager(database), generation, application);
      final var publicationFailure = new IllegalStateException("Subscriber publication failed");
      final var ackFailure = new IllegalStateException("Kafka offset acknowledgment failed");
      assertThatThrownBy(() -> delivery.deliver(record, snapshot -> {
        assertThat(snapshot.instrumentSequence()).isEqualTo(1);
        assertThat(count("market_data_source_inbox")).isEqualTo(1);
        throw publicationFailure;
      }, () -> {
        assertThat(count("market_data_instrument_latest")).isEqualTo(1);
        throw ackFailure;
      }))
          .isSameAs(ackFailure)
          .satisfies(failed -> assertThat(failed.getSuppressed())
              .containsExactly(publicationFailure));
      assertThat(count("market_data_source_inbox")).isEqualTo(1);
      assertThat(count("market_data_order_book_entries")).isEqualTo(1);
      assertThat(latest().instrumentSequence()).isEqualTo(1);

      final var replay = delivery.deliver(record, ignored -> {
        throw new AssertionError("A physical replay cannot republish a visible update");
      }, () -> {});
      assertThat(replay.outcome()).isEqualTo(JdbcSourceLedger.Outcome.PHYSICAL_REPLAY);
      assertThat(replay.visibleSnapshot()).isEmpty();
    }

    @Test
    void sourceDeliveryRejectsPreCommitSnapshotFailureWithoutAcknowledging()
        throws Exception {
      jdbc.execute("ALTER TABLE market_data.market_data_instrument_latest "
          + "ADD CONSTRAINT reject_new_snapshot CHECK (instrument_sequence < 1)");
      final var delivered = new AtomicBoolean();
      final var event = rested(COMMAND_ID, ORDER_ID, 100, 105_000);
      final var delivery = new SourceDeliveryCoordinator(
          new DataSourceTransactionManager(database), generation, application);
      assertThatThrownBy(() -> delivery.deliver(originalKafkaRecord(event, 0), () -> delivered.set(true))).rootCause().isInstanceOf(SQLException.class)
          .extracting(failure -> ((SQLException) failure).getSQLState())
          .isEqualTo("23514");
      assertThat(delivered).isFalse();
      assertThat(count("market_data_source_inbox")).isZero();
      assertThat(count("market_data_order_book_entries")).isZero();
      assertThat(count("market_data_instrument_latest")).isZero();
      jdbc.execute("ALTER TABLE market_data.market_data_instrument_latest "
          + "DROP CONSTRAINT reject_new_snapshot");
      assertThat(delivery.deliver(originalKafkaRecord(event, 0), () -> delivered.set(true))
          .outcome()).isEqualTo(JdbcSourceLedger.Outcome.APPENDED);
      assertThat(delivered).isTrue();
    }

    @Test
    void sourceDeliveryTimesOutOnContendedProgressLockWithoutAcknowledging()
        throws Exception {
      final var event = rested(COMMAND_ID, ORDER_ID, 100, 105_000);
      final var record = originalKafkaRecord(event, 0);
      final var delivery = new SourceDeliveryCoordinator(
          new DataSourceTransactionManager(database), generation, application);
      final var acknowledged = new AtomicBoolean();
      try (var blocker = transaction()) {
        final UUID held =
            JdbcClient.create(new SingleConnectionDataSource(blocker, true))
                .sql(
                    "SELECT generation_id FROM market_data.market_data_partition_progress "
                        + "WHERE partition_id=0 FOR UPDATE")
                .query((rs, rowNum) -> rs.getObject(1, UUID.class))
                .single();
        assertThat(held).isNotNull();
        // Fail-safe release in a broken implementation: this test must not hang
        // indefinitely if the runtime lock timeout is accidentally removed.
        final var release = Executors.newSingleThreadScheduledExecutor(
            Thread.ofVirtual().factory());
        try {
          final var watchdog = release.schedule(() -> {
            try {
              blocker.rollback();
            } catch (SQLException failed) {
              throw new IllegalStateException("Cannot release held progress row", failed);
            }
          }, 7, TimeUnit.SECONDS);
          try {
            assertThatThrownBy(() -> delivery.deliver(record, () -> acknowledged.set(true)))
                .rootCause().isInstanceOf(SQLException.class)
                .extracting(failure -> ((SQLException) failure).getSQLState())
                .isEqualTo("55P03");
            assertThat(acknowledged).isFalse();
            assertThat(count("market_data_source_inbox")).isZero();
          } finally {
            watchdog.cancel(false);
          }
        } finally {
          release.shutdownNow();
        }
        blocker.rollback();
      }
      assertThat(delivery.deliver(record, () -> acknowledged.set(true))
          .outcome()).isEqualTo(JdbcSourceLedger.Outcome.APPENDED);
      assertThat(acknowledged).isTrue();
    }
  }

  @Nested
  class CommittedSnapshotBootstrap {
    @Test
    void committedBootstrapReadsExactLatestAndRejectsCorruptSourceMetadata()
        throws Exception {
      final var reader = new JdbcBookSnapshotStore(database, generation);
      assertThat(reader.loadCommitted()).isEmpty();
      final var committed = applyRested(rested(COMMAND_ID, ORDER_ID, 100, 105_000), 0)
          .visibleSnapshot().orElseThrow();
      assertThat(reader.loadCommitted()).containsExactly(committed);
      jdbc.update("UPDATE market_data.market_data_instrument_latest SET snapshot_payload=?",
          ProtobufBookSnapshotCodec.toProto(committed)
              .toBuilder().clearTotalAskOrderCount().build().toByteArray());
      assertThatThrownBy(reader::loadCommitted)
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("identity");
      jdbc.update("UPDATE market_data.market_data_instrument_latest SET snapshot_payload=?",
          ProtobufBookSnapshotCodec.toBytes(committed));
      jdbc.update("UPDATE market_data.market_data_instrument_latest "
          + "SET source_offset_value = source_offset_value + 1");
      assertThatThrownBy(reader::loadCommitted)
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("source");
    }

    @Test
    void committedBootstrapTimesOutInsteadOfHoldingSubscriberOnBlockedTable()
        throws Exception {
      try (var blocker = transaction()) {
        new JdbcTemplate(new SingleConnectionDataSource(blocker, true))
            .execute(
                "LOCK TABLE market_data.market_data_instrument_latest "
                    + "IN ACCESS EXCLUSIVE MODE");
        final var reader = new JdbcBookSnapshotStore(database, generation);
        final var watchdog = Executors.newSingleThreadScheduledExecutor(
            Thread.ofVirtual().factory());
        try {
          final var release = watchdog.schedule(() -> {
            try {
              blocker.rollback();
            } catch (SQLException failure) {
              throw new IllegalStateException("Cannot release bootstrap lock", failure);
            }
          }, 7, TimeUnit.SECONDS);
          try {
            assertThatThrownBy(reader::loadCommitted)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Cannot read committed");
          } finally {
            release.cancel(false);
          }
        } finally {
          watchdog.shutdownNow();
        }
        blocker.rollback();
      }
    }
  }

  private ConsumerRecord<byte[], byte[]> originalKafkaRecord(MatchingEvent event, long offset) {
    return new ConsumerRecord<>("matching.events", PARTITION, offset, OBSERVED_AT + offset,
        TimestampType.CREATE_TIME, 32, event.getSerializedSize(),
        event.getEventId().toByteArray(), event.toByteArray(), new RecordHeaders(),
        Optional.empty());
  }

  private MatchingEvent trade(String makerAccount, long quantity, long makerLeaves) {
    final UUID command = UUID.randomUUID();
    final var maker = TradeLeg.newBuilder().setOrderId(ORDER_ID).setAccountId(makerAccount)
        .setSide(Side.SIDE_BUY).setCumulativeQuantityShares(100 - makerLeaves)
        .setLeavesQuantityShares(makerLeaves).setAveragePriceUnits(105_000)
        .setResultingState(makerLeaves == 0 ? TradeLegState.TRADE_LEG_STATE_FILLED
            : TradeLegState.TRADE_LEG_STATE_PARTIALLY_FILLED);
    final var taker = TradeLeg.newBuilder().setOrderId(UUID.randomUUID().toString())
        .setAccountId(UUID.randomUUID().toString()).setSide(Side.SIDE_SELL)
        .setCumulativeQuantityShares(quantity).setAveragePriceUnits(105_000)
        .setResultingState(TradeLegState.TRADE_LEG_STATE_FILLED);
    return rested(command.toString(), ORDER_ID, 100, 105_000).toBuilder()
        .setEventType(MatchingEventType.MATCHING_EVENT_TYPE_TRADE_EXECUTED)
        .setTradeExecuted(TradeExecuted.newBuilder()
            .setInstrument(VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2330"))
            .setMaker(maker).setTaker(taker).setAggressorSide(Side.SIDE_SELL)
            .setQuantityShares(quantity).setPriceUnits(105_000)
            .setExecutedAtUnixMs(1_786_410_000_999L))
        .build();
  }

  private MatchingEvent rested(
      String commandId, String orderId, long leaves, long price) {
    return buildRested(commandId, orderId, leaves, price)
        .build();
  }

  private MatchingEvent restedAsk(
      String commandId, String orderId, long leaves, long price) {
    final var builder = buildRested(commandId, orderId, leaves, price);
    builder.getOrderRestedBuilder().setSide(Side.SIDE_SELL);
    return builder.build();
  }

  private MatchingEvent.Builder buildRested(
      String commandId, String orderId, long leaves, long price) {
    return MatchingEvent.newBuilder()
        .setSchemaVersion(1)
        .setEventId(ByteString.copyFrom(MatchingEventKey.encode(UUID.fromString(commandId), 0)))
        .setTradingSessionId(SESSION).setPartitionId(PARTITION)
        .setSourceCommandId(commandId).setSourceInputOffset(SOURCE_INPUT_OFFSET)
        .setOutputIndex(0).setRoutingAlgorithmVersion(generation.routingAlgorithmVersion())
        .setArtifactIdentity(ArtifactIdentity.newBuilder()
            .setTradingDay(generation.artifactDay().toString())
            .setContentSha256(generation.artifactSha256()))
        .setEventType(MatchingEventType.MATCHING_EVENT_TYPE_ORDER_RESTED)
        .setOrderRested(OrderRested.newBuilder()
            .setOrderId(orderId).setAccountId(ACCOUNT_ID)
            .setInstrument(VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2330"))
            .setSide(Side.SIDE_BUY).setRestingPriceUnits(price).setLeavesQuantityShares(leaves));
  }

  private BookProjectionService.ApplyResult applyRested(
      MatchingEvent event, long kafkaOffset) throws Exception {
    final var source = application.validate(
        MatchingEventTestHarness.kafkaRecord(
            PARTITION, kafkaOffset, OBSERVED_AT + kafkaOffset, event),
        generation);
    try (var transaction = transaction()) {
      final var result = application.apply(transaction, source);
      transaction.commit();
      return result;
    }
  }

  private BookSnapshot latest() throws Exception {
    return ProtobufBookSnapshotCodec.parseBytes(jdbc.queryForObject(
        "SELECT snapshot_payload FROM market_data.market_data_instrument_latest",
        byte[].class));
  }

  private Connection transaction() throws SQLException {
    final var connection = database.getConnection();
    connection.setAutoCommit(false);
    return connection;
  }

  private long count(String table) {
    return Objects.requireNonNull(jdbc.queryForObject(
        "SELECT count(*) FROM market_data." + table, Long.class),
        "PostgreSQL count query must return a row");
  }
}
