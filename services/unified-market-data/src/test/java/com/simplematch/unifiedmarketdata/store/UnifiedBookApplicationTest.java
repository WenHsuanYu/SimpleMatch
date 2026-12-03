package com.simplematch.unifiedmarketdata.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.contracts.common.v2.Side;
import com.simplematch.contracts.common.v2.VenueInstrument;
import com.simplematch.contracts.marketdata.runtime.v1.MarketDataSnapshot;
import com.simplematch.contracts.matching.runtime.v1.ArtifactIdentity;
import com.simplematch.contracts.matching.runtime.v1.CancellationReason;
import com.simplematch.contracts.matching.runtime.v1.MatchingEvent;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventIdentityV1;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventType;
import com.simplematch.contracts.matching.runtime.v1.OrderRested;
import com.simplematch.contracts.matching.runtime.v1.OrderTerminal;
import com.simplematch.contracts.matching.runtime.v1.TradeExecuted;
import com.simplematch.contracts.matching.runtime.v1.TradeLeg;
import com.simplematch.contracts.matching.runtime.v1.TradeLegState;
import com.simplematch.unifiedmarketdata.store.JdbcUnifiedSourceLedger.Generation;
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
import org.springframework.jdbc.core.JdbcTemplate;

/** Real PostgreSQL 18.4 evidence for one validated resting event and its complete Book view. */
class UnifiedBookApplicationTest {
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
  private UnifiedBookApplication application;

  @BeforeEach
  void freshV1WithPinnedVerifiedGeneration() throws Exception {
    database = PostgresTestDatabase.create("unified-market-data");
    jdbc = new JdbcTemplate(database);
    jdbc.execute("CREATE SCHEMA unified_market_data");
    Flyway.configure().dataSource(database).schemas("unified_market_data")
        .defaultSchema("unified_market_data")
        .locations("classpath:db/migration/unified-market-data")
        .createSchemas(false).baselineOnMigrate(false).load().migrate();
    generation = new Generation(UUID.randomUUID(), SESSION, LocalDate.of(2026, 12, 1),
        "a".repeat(64), "stable-least-loaded-v1");
    try (var transaction = transaction()) {
      new JdbcUnifiedSourceLedger().pinVerifiedGeneration(transaction,
          new VerifiedSourceBoundary(generation, "sha256:" + "b".repeat(64),
              new long[5], Uuid.randomUuid(), Uuid.randomUuid(), new byte[32]));
      transaction.commit();
    }
    application = new UnifiedBookApplication();
  }

  @Nested
  class BookMutationContract {
    @Test
    void validatedRestingEventCommitsLedgerBookAndCompleteTopFiveTogether() throws Exception {
      final MatchingEvent event = rested(COMMAND_ID, ORDER_ID, 100, 105_000);
      assertThatThrownBy(() -> application.validate(
          new byte[32], event.toByteArray(), PARTITION, 0, OBSERVED_AT, generation))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("Kafka key");
      assertThatThrownBy(() -> application.validate(
          event.getEventId().toByteArray(), event.toByteArray(),
          PARTITION - 1, 0, OBSERVED_AT, generation))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("Kafka partition");
      assertThatThrownBy(() -> application.validate(
          event.getEventId().toByteArray(), event.toByteArray(), PARTITION, 0, OBSERVED_AT,
          new Generation(UUID.randomUUID(), SESSION, generation.artifactDay(),
              generation.artifactSha256(), "wrong-routing")))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("unpinned");
      final var source = application.validate(
          event.getEventId().toByteArray(), event.toByteArray(),
          PARTITION, 0, OBSERVED_AT, generation);

      final UnifiedBookApplication.ApplyResult result;
      try (var transaction = transaction()) {
        result = application.apply(transaction, source);
        transaction.commit();
      }

      assertThat(result.outcome()).isEqualTo(JdbcUnifiedSourceLedger.Outcome.APPENDED);
      assertThat(result.visibleSnapshot()).isPresent();
      final var snapshot = result.visibleSnapshot().orElseThrow();
      assertThat(snapshot.getSchemaVersion()).isEqualTo(1);
      assertThat(snapshot.getIsSnapshot()).isTrue();
      assertThat(snapshot.getEventId()).matches("[0-9a-f]{64}");
      assertThat(snapshot.getSourceMatchingEventId()).isEqualTo(
          HexFormat.of().formatHex(event.getEventId().toByteArray()));
      assertThat(snapshot.getTradingSessionId()).isEqualTo(SESSION);
      assertThat(snapshot.getVenueMic()).isEqualTo("XTAI");
      assertThat(snapshot.getSymbol()).isEqualTo("2330");
      assertThat(snapshot.getInstrumentSequence()).isEqualTo(1);
      assertThat(snapshot.getSourcePartitionId()).isEqualTo(PARTITION);
      assertThat(snapshot.getSourceKafkaOffset()).isZero();
      assertThat(snapshot.getGeneratedAtUnixMs()).isEqualTo(OBSERVED_AT);
      assertThat(snapshot.getHasLastTrade()).isFalse();
      assertThat(snapshot.getAsksCount()).isZero();
      assertThat(snapshot.getBidsCount()).isEqualTo(1);
      assertThat(snapshot.getBids(0).getPriceUnits()).isEqualTo(105_000);
      assertThat(snapshot.getBids(0).getQuantityShares()).isEqualTo(100);

      assertThat(count("unified_source_inbox")).isEqualTo(1);
      assertThat(count("unified_order_book_entries")).isEqualTo(1);
      assertThat(count("unified_instrument_latest")).isEqualTo(1);
      assertThat(jdbc.queryForObject(
          "SELECT source_input_offset FROM unified_market_data.unified_source_inbox "
              + "WHERE partition_id=3 AND offset_value=0", Long.class))
          .isEqualTo(SOURCE_INPUT_OFFSET);
      assertThat(jdbc.queryForObject(
          "SELECT leaves_quantity_shares FROM unified_market_data.unified_order_book_entries "
              + "WHERE order_id=?", Long.class, UUID.fromString(ORDER_ID))).isEqualTo(100L);
      final byte[] durable = jdbc.queryForObject(
          "SELECT snapshot_payload FROM unified_market_data.unified_instrument_latest "
              + "WHERE venue_mic='XTAI' AND symbol='2330'", byte[].class);
      assertThat(MarketDataSnapshot.parseFrom(durable)).isEqualTo(snapshot);
      assertThat(jdbc.queryForObject(
          "SELECT generation_id FROM unified_market_data.unified_instrument_latest "
              + "WHERE venue_mic='XTAI' AND symbol='2330'", UUID.class)).isEqualTo(generation.id());
      try (var transaction = transaction()) {
        assertThat(new JdbcUnifiedSourceLedger().checkpoint(transaction, PARTITION)
            .expectedNextOffset()).isEqualTo(1L);
        transaction.commit();
      }
    }

    @Test
    void sixthRestingLevelIsDurableButInvisibleAndSubsequentSnapshotsAreComplete()
        throws Exception {
      for (int index = 0; index < 6; index++) {
        final var event = rested(
            UUID.randomUUID().toString(), UUID.randomUUID().toString(),
            100, 110_000L - index);
        final var result = applyRested(event, index);
        assertThat(result.outcome()).isEqualTo(JdbcUnifiedSourceLedger.Outcome.APPENDED);
        if (index < 5) {
          assertThat(result.visibleSnapshot()).isPresent();
          final var snapshot = result.visibleSnapshot().orElseThrow();
          assertThat(snapshot.getInstrumentSequence()).isEqualTo(index + 1L);
          assertThat(snapshot.getBidsCount()).isEqualTo(index + 1);
        } else {
          assertThat(result.visibleSnapshot()).isEmpty();
        }
      }
      assertThat(count("unified_order_book_entries")).isEqualTo(6);
      assertThat(count("unified_source_inbox")).isEqualTo(6);
      final var lastVisible = latest();
      assertThat(lastVisible.getInstrumentSequence()).isEqualTo(5L);
      assertThat(lastVisible.getSourceKafkaOffset()).isEqualTo(4L);
      assertThat(lastVisible.getBidsCount()).isEqualTo(5);
      assertThat(lastVisible.getBids(0).getPriceUnits()).isEqualTo(110_000);
      assertThat(lastVisible.getBids(4).getPriceUnits()).isEqualTo(109_996);

      final var ask = rested(
          UUID.randomUUID().toString(), UUID.randomUUID().toString(),
          35, 110_010, Side.SIDE_SELL);
      final var askResult = applyRested(ask, 6);
      assertThat(askResult.visibleSnapshot()).isPresent();
      final var complete = askResult.visibleSnapshot().orElseThrow();
      assertThat(complete.getInstrumentSequence()).isEqualTo(6);
      assertThat(complete.getBidsCount()).isEqualTo(5);
      assertThat(complete.getAsksCount()).isEqualTo(1);
      assertThat(complete.getAsks(0).getPriceUnits()).isEqualTo(110_010);
      assertThat(complete.getAsks(0).getQuantityShares()).isEqualTo(35);
      assertThat(latest()).isEqualTo(complete);

      final var samePrice = rested(
          UUID.randomUUID().toString(), UUID.randomUUID().toString(),
          25, 110_000);
      final var aggregate = applyRested(samePrice, 7).visibleSnapshot().orElseThrow();
      assertThat(aggregate.getInstrumentSequence()).isEqualTo(7);
      assertThat(aggregate.getBids(0).getQuantityShares()).isEqualTo(125);
      assertThat(aggregate.getBidsCount()).isEqualTo(5);
      assertThat(aggregate.getAsksCount()).isEqualTo(1);
      assertThat(count("unified_order_book_entries")).isEqualTo(8);
      assertThat(latest()).isEqualTo(aggregate);
      try (var transaction = transaction()) {
        assertThat(new JdbcUnifiedSourceLedger().checkpoint(transaction, PARTITION)
            .expectedNextOffset()).isEqualTo(8);
        transaction.commit();
      }
    }

    @Test
    void rejectedBookInsertRollsBackSourceAndBothReplaysNeverReapply() throws Exception {
      final MatchingEvent event = rested(COMMAND_ID, ORDER_ID, 100, 105_000);
      final byte[] raw = event.toByteArray();
      final byte[] key = event.getEventId().toByteArray();
      final var original = application.validate(key, raw, PARTITION, 0, OBSERVED_AT, generation);
      // Inject a real Book write failure *after* ledger.append has inserted its Inbox.
      jdbc.execute("ALTER TABLE unified_market_data.unified_order_book_entries "
          + "ADD CONSTRAINT reject_valid_order CHECK (order_id <> '" + ORDER_ID + "'::uuid)");
      try (var transaction = transaction()) {
        assertThatThrownBy(() -> application.apply(transaction, original))
            .isInstanceOf(SQLException.class)
            .extracting(failure -> ((SQLException) failure).getSQLState())
            .isEqualTo("23514");
        transaction.rollback();
      }
      assertThat(count("unified_source_inbox")).isZero();
      assertThat(count("unified_order_book_entries")).isZero();
      assertThat(count("unified_instrument_latest")).isZero();
      assertThat(jdbc.queryForObject(
          "SELECT expected_next_offset FROM unified_market_data.unified_partition_progress "
              + "WHERE partition_id=3", Long.class)).isZero();

      jdbc.execute("ALTER TABLE unified_market_data.unified_order_book_entries "
          + "DROP CONSTRAINT reject_valid_order");
      try (var transaction = transaction()) {
        assertThat(application.apply(transaction, original).outcome())
            .isEqualTo(JdbcUnifiedSourceLedger.Outcome.APPENDED);
        transaction.commit();
      }
      final byte[] beforeReplay = jdbc.queryForObject(
          "SELECT snapshot_payload FROM unified_market_data.unified_instrument_latest",
          byte[].class);
      try (var transaction = transaction()) {
        final var physicalReplay = application.apply(transaction, original);
        assertThat(physicalReplay.outcome())
            .isEqualTo(JdbcUnifiedSourceLedger.Outcome.PHYSICAL_REPLAY);
        assertThat(physicalReplay.visibleSnapshot()).isEmpty();
        transaction.commit();
      }
      final var businessReplay = application.validate(
          key, raw, PARTITION, 1, OBSERVED_AT + 1, generation);
      try (var transaction = transaction()) {
        final var result = application.apply(transaction, businessReplay);
        assertThat(result.outcome()).isEqualTo(JdbcUnifiedSourceLedger.Outcome.BUSINESS_REPLAY);
        assertThat(result.visibleSnapshot()).isEmpty();
        transaction.commit();
      }
      assertThat(count("unified_source_inbox")).isEqualTo(2);
      assertThat(count("unified_order_book_entries")).isEqualTo(1);
      assertThat(count("unified_instrument_latest")).isEqualTo(1);
      assertThat(jdbc.queryForObject(
          "SELECT snapshot_payload FROM unified_market_data.unified_instrument_latest",
          byte[].class)).isEqualTo(beforeReplay);
      try (var transaction = transaction()) {
        assertThat(new JdbcUnifiedSourceLedger().checkpoint(transaction, PARTITION)
            .expectedNextOffset()).isEqualTo(2L);
        transaction.commit();
      }
    }

    @Test
    void tradesReduceThenRemoveMakerAndPersistLastTradeExactlyOnce() throws Exception {
      applyRested(rested(COMMAND_ID, ORDER_ID, 100, 105_000), 0);
      final var partial = trade(ACCOUNT_ID, 40, 60);
      final var snapshot = applyRested(partial, 1).visibleSnapshot().orElseThrow();
      assertThat(snapshot.getInstrumentSequence()).isEqualTo(2L);
      assertThat(snapshot.getBids(0).getQuantityShares()).isEqualTo(60);
      assertThat(snapshot.getHasLastTrade()).isTrue();
      assertThat(snapshot.getLastTradePriceUnits()).isEqualTo(105_000);
      assertThat(snapshot.getLastTradeQuantityShares()).isEqualTo(40);
      assertThat(latest()).isEqualTo(snapshot);
      assertThat(applyRested(partial, 1).outcome())
          .isEqualTo(JdbcUnifiedSourceLedger.Outcome.PHYSICAL_REPLAY);
      assertThat(applyRested(partial, 2).outcome())
          .isEqualTo(JdbcUnifiedSourceLedger.Outcome.BUSINESS_REPLAY);
      assertThat(latest()).isEqualTo(snapshot);
      final var filled = applyRested(trade(ACCOUNT_ID, 60, 0), 3)
          .visibleSnapshot().orElseThrow();
      assertThat(filled.getInstrumentSequence()).isEqualTo(3);
      assertThat(filled.getBidsCount()).isZero();
      assertThat(filled.getLastTradeQuantityShares()).isEqualTo(60);
      assertThat(count("unified_order_book_entries")).isZero();
      assertThat(count("unified_source_inbox")).isEqualTo(4);
      assertThat(latest()).isEqualTo(filled);
      try (var transaction = transaction()) {
        assertThat(new JdbcUnifiedSourceLedger().checkpoint(transaction, PARTITION)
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
        final var source = application.validate(invalid.getEventId().toByteArray(),
            invalid.toByteArray(), PARTITION, 1, OBSERVED_AT + 1, generation);
        try (var transaction = transaction()) {
          assertThatThrownBy(() -> application.apply(transaction, source))
              .isInstanceOf(IllegalStateException.class);
          transaction.rollback();
        }
        assertThat(latest()).isEqualTo(before);
        assertThat(count("unified_source_inbox")).isEqualTo(1);
      }
      final var valid = trade(ACCOUNT_ID, 40, 60);
      final var source = application.validate(valid.getEventId().toByteArray(),
          valid.toByteArray(), PARTITION, 1, OBSERVED_AT + 1, generation);
      jdbc.execute("ALTER TABLE unified_market_data.unified_instrument_latest "
          + "ADD CONSTRAINT reject_trade_snapshot CHECK (instrument_sequence = 1)");
      try (var transaction = transaction()) {
        assertThatThrownBy(() -> application.apply(transaction, source))
            .isInstanceOf(SQLException.class)
            .extracting(failure -> ((SQLException) failure).getSQLState())
            .isEqualTo("23514");
        transaction.rollback();
      }
      assertThat(latest()).isEqualTo(before);
      assertThat(count("unified_source_inbox")).isEqualTo(1);
      assertThat(jdbc.queryForObject(
          "SELECT leaves_quantity_shares FROM unified_market_data.unified_order_book_entries",
          Long.class)).isEqualTo(100);
      try (var transaction = transaction()) {
        assertThat(new JdbcUnifiedSourceLedger().checkpoint(transaction, PARTITION)
            .expectedNextOffset()).isEqualTo(1);
        transaction.commit();
      }
      jdbc.execute("ALTER TABLE unified_market_data.unified_instrument_latest "
          + "DROP CONSTRAINT reject_trade_snapshot");
      assertThat(applyRested(valid, 1).visibleSnapshot().orElseThrow()
          .getBids(0).getQuantityShares()).isEqualTo(60);
    }

    @Test
    void aggregateOverflowRejectsSecondRestingOrderWithoutAdvancingProgress() throws Exception {
      final var first = rested(COMMAND_ID, ORDER_ID, Long.MAX_VALUE, 105_000);
      final var before = applyRested(first, 0).visibleSnapshot().orElseThrow();
      assertThat(before.getBids(0).getQuantityShares()).isEqualTo(Long.MAX_VALUE);
      final var second = rested(UUID.randomUUID().toString(), UUID.randomUUID().toString(),
          1, 105_000);
      final var source = application.validate(second.getEventId().toByteArray(),
          second.toByteArray(), PARTITION, 1, OBSERVED_AT + 1, generation);
      try (var transaction = transaction()) {
        assertThatThrownBy(() -> application.apply(transaction, source))
            .isInstanceOf(ArithmeticException.class);
        transaction.rollback();
      }
      assertThat(latest()).isEqualTo(before);
      assertThat(count("unified_order_book_entries")).isEqualTo(1);
      assertThat(count("unified_source_inbox")).isEqualTo(1);
      try (var transaction = transaction()) {
        assertThat(new JdbcUnifiedSourceLedger().checkpoint(transaction, PARTITION)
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
      final byte[] first = latest().toByteArray();
      final var reconstructed = PostgresTestDatabase.create("unified-market-data");
      final var fresh = new JdbcTemplate(reconstructed);
      fresh.execute("CREATE SCHEMA unified_market_data");
      Flyway.configure().dataSource(reconstructed).schemas("unified_market_data")
          .defaultSchema("unified_market_data")
          .locations("classpath:db/migration/unified-market-data")
          .createSchemas(false).baselineOnMigrate(false).load().migrate();
      try (var connection = reconstructed.getConnection()) {
        connection.setAutoCommit(false);
        new JdbcUnifiedSourceLedger().pinVerifiedGeneration(connection,
            new VerifiedSourceBoundary(generation, "sha256:" + "b".repeat(64),
                new long[5], Uuid.randomUuid(), Uuid.randomUuid(), new byte[32]));
        connection.commit();
      }
      try (var connection = reconstructed.getConnection()) {
        connection.setAutoCommit(false);
        application.apply(connection, application.validate(record, generation));
        connection.commit();
      }
      assertThat(fresh.queryForObject(
          "SELECT snapshot_payload FROM unified_market_data.unified_instrument_latest",
          byte[].class)).isEqualTo(first);
      assertThatThrownBy(() -> application.validate(
          new ConsumerRecord<>("matching.events", PARTITION, 1,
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
      final var cancelled = terminal(MatchingEventType.MATCHING_EVENT_TYPE_ORDER_CANCELLED,
          CancellationReason.CANCELLATION_REASON_USER_REQUEST, ORDER_ID, ACCOUNT_ID, 100);
      final var afterCancel = applyRested(cancelled, 1).visibleSnapshot().orElseThrow();
      assertThat(afterCancel.getInstrumentSequence()).isEqualTo(2);
      assertThat(afterCancel.getBidsCount()).isZero();
      assertThat(afterCancel.getHasLastTrade()).isFalse();
      assertThat(count("unified_order_book_entries")).isZero();
      assertThat(applyRested(cancelled, 1).outcome())
          .isEqualTo(JdbcUnifiedSourceLedger.Outcome.PHYSICAL_REPLAY);
      assertThat(applyRested(cancelled, 2).outcome())
          .isEqualTo(JdbcUnifiedSourceLedger.Outcome.BUSINESS_REPLAY);

      final var order = UUID.randomUUID().toString();
      applyRested(rested(UUID.randomUUID().toString(), order, 75, 106_000), 3);
      final var expired = terminal(MatchingEventType.MATCHING_EVENT_TYPE_ORDER_EXPIRED,
          CancellationReason.CANCELLATION_REASON_SESSION_EXPIRED, order, ACCOUNT_ID, 75);
      final var afterExpiry = applyRested(expired, 4).visibleSnapshot().orElseThrow();
      assertThat(afterExpiry.getBidsCount()).isZero();
      assertThat(afterExpiry.getInstrumentSequence()).isEqualTo(4);
      assertThat(count("unified_order_book_entries")).isZero();
      assertThat(count("unified_source_inbox")).isEqualTo(5);
      assertThat(latest()).isEqualTo(afterExpiry);
    }

    @Test
    void iocAndFokTerminalsAdvanceSourceButNeverMutateUnrestedTakerBook()
        throws Exception {
      final var original = applyRested(rested(COMMAND_ID, ORDER_ID, 100, 105_000), 0)
          .visibleSnapshot().orElseThrow();
      final var ioc = terminal(MatchingEventType.MATCHING_EVENT_TYPE_ORDER_CANCELLED,
          CancellationReason.CANCELLATION_REASON_IOC_REMAINDER,
          UUID.randomUUID().toString(), UUID.randomUUID().toString(), 50);
      final var fok = terminal(MatchingEventType.MATCHING_EVENT_TYPE_ORDER_CANCELLED,
          CancellationReason.CANCELLATION_REASON_FOK_NOT_FILLED,
          UUID.randomUUID().toString(), UUID.randomUUID().toString(), 80);
      assertThat(applyRested(ioc, 1).visibleSnapshot()).isEmpty();
      assertThat(applyRested(fok, 2).visibleSnapshot()).isEmpty();
      assertThat(latest()).isEqualTo(original);
      assertThat(count("unified_order_book_entries")).isEqualTo(1);
      assertThat(count("unified_source_inbox")).isEqualTo(3);
      try (var transaction = transaction()) {
        assertThat(new JdbcUnifiedSourceLedger().checkpoint(transaction, PARTITION)
            .expectedNextOffset()).isEqualTo(3);
        transaction.commit();
      }
    }

    @Test
    void invalidTerminalOwnershipOrQuantityCannotCommitSourceProgress()
        throws Exception {
      final var before = applyRested(rested(COMMAND_ID, ORDER_ID, 100, 105_000), 0)
          .visibleSnapshot().orElseThrow();
      final var wrongAccount = terminal(MatchingEventType.MATCHING_EVENT_TYPE_ORDER_CANCELLED,
          CancellationReason.CANCELLATION_REASON_USER_REQUEST,
          ORDER_ID, UUID.randomUUID().toString(), 100);
      final var wrongLeaves = terminal(MatchingEventType.MATCHING_EVENT_TYPE_ORDER_EXPIRED,
          CancellationReason.CANCELLATION_REASON_SESSION_EXPIRED, ORDER_ID, ACCOUNT_ID, 99);
      final var absent = terminal(MatchingEventType.MATCHING_EVENT_TYPE_ORDER_CANCELLED,
          CancellationReason.CANCELLATION_REASON_USER_REQUEST,
          UUID.randomUUID().toString(), ACCOUNT_ID, 100);
      for (var invalid : List.of(wrongAccount, wrongLeaves, absent)) {
        final var source = application.validate(invalid.getEventId().toByteArray(),
            invalid.toByteArray(), PARTITION, 1, OBSERVED_AT + 1, generation);
        try (var transaction = transaction()) {
          assertThatThrownBy(() -> application.apply(transaction, source))
              .isInstanceOf(IllegalStateException.class);
          transaction.rollback();
        }
        assertThat(latest()).isEqualTo(before);
        assertThat(count("unified_source_inbox")).isEqualTo(1);
      }
    }
  }

  private MatchingEvent terminal(MatchingEventType type, CancellationReason reason,
      String orderId, String accountId, long leaves) {
    final var command = UUID.randomUUID().toString();
    final var payload = OrderTerminal.newBuilder().setOrderId(orderId).setAccountId(accountId)
        .setInstrument(VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2330"))
        .setSide(Side.SIDE_BUY).setLeavesQuantityShares(leaves).setReason(reason).build();
    final var builder = rested(command, ORDER_ID, 100, 105_000).toBuilder().setEventType(type);
    return (type == MatchingEventType.MATCHING_EVENT_TYPE_ORDER_EXPIRED
        ? builder.setOrderExpired(payload) : builder.setOrderCancelled(payload)).build();
  }

  @Nested
  class SourceDeliveryContract {
    @Test
    void sourceDeliveryAcknowledgesOnlyCommittedBookAndReplaysAfterAckFailure()
        throws Exception {
      final var event = rested(COMMAND_ID, ORDER_ID, 100, 105_000);
      final var record = originalKafkaRecord(event, 0);
      final var delivery = new UnifiedSourceDelivery(database, generation, application);
      final var committedAtAck = new AtomicBoolean();
      final var committed = delivery.deliver(record, () -> {
        committedAtAck.set(count("unified_source_inbox") == 1
            && count("unified_order_book_entries") == 1
            && count("unified_instrument_latest") == 1);
      });
      assertThat(committed.outcome()).isEqualTo(JdbcUnifiedSourceLedger.Outcome.APPENDED);
      assertThat(committedAtAck).isTrue();

      assertThatThrownBy(() -> delivery.deliver(originalKafkaRecord(event, 0), () -> {
        throw new IllegalStateException("Injected Kafka ACK failure after durable commit");
      })).isInstanceOf(IllegalStateException.class).hasMessageContaining("ACK failure");
      assertThat(count("unified_source_inbox")).isEqualTo(1);
      assertThat(count("unified_order_book_entries")).isEqualTo(1);

      final var replayed = new AtomicBoolean();
      final var replay = delivery.deliver(record, () -> replayed.set(true));
      assertThat(replay.outcome()).isEqualTo(JdbcUnifiedSourceLedger.Outcome.PHYSICAL_REPLAY);
      assertThat(replay.visibleSnapshot()).isEmpty();
      assertThat(replayed).isTrue();
      assertThat(count("unified_source_inbox")).isEqualTo(1);
    }

    @Test
    void committedSnapshotIsAttemptedBeforeKafkaAckAndFailedFanoutCannotPreventAck()
        throws Exception {
      final var delivery = new UnifiedSourceDelivery(database, generation, application);
      final var calls = new ArrayList<String>();
      final var first = originalKafkaRecord(rested(COMMAND_ID, ORDER_ID, 100, 105_000), 0);
      final var result = delivery.deliver(first, snapshot -> {
        assertThat(count("unified_source_inbox")).isEqualTo(1);
        assertThat(count("unified_instrument_latest")).isEqualTo(1);
        assertThat(snapshot.getInstrumentSequence()).isEqualTo(1);
        calls.add("publish");
      }, () -> calls.add("ack"));
      assertThat(result.outcome()).isEqualTo(JdbcUnifiedSourceLedger.Outcome.APPENDED);
      assertThat(calls).containsExactly("publish", "ack");

      final var second = originalKafkaRecord(rested(
          UUID.randomUUID().toString(), UUID.randomUUID().toString(), 100, 105_000), 1);
      final var acknowledged = new AtomicBoolean();
      assertThatThrownBy(() -> delivery.deliver(second, snapshot -> {
        assertThat(count("unified_source_inbox")).isEqualTo(2);
        throw new IllegalStateException("Injected public stream publication failure");
      }, () -> acknowledged.set(true))).isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("publication failure");
      assertThat(acknowledged).isTrue();
      assertThat(count("unified_source_inbox")).isEqualTo(2);
      assertThat(count("unified_order_book_entries")).isEqualTo(2);
      assertThat(latest().getInstrumentSequence()).isEqualTo(2);
    }

    @Test
    void simultaneousPublicationAndKafkaAckFailuresPreservePrimaryFailureAndDurableBook()
        throws Exception {
      final var record = originalKafkaRecord(rested(COMMAND_ID, ORDER_ID, 100, 105_000), 0);
      final var delivery = new UnifiedSourceDelivery(database, generation, application);
      final var publicationFailure = new IllegalStateException("Subscriber publication failed");
      final var ackFailure = new IllegalStateException("Kafka offset acknowledgment failed");
      assertThatThrownBy(() -> delivery.deliver(record,
          snapshot -> {
            assertThat(snapshot.getInstrumentSequence()).isEqualTo(1);
            assertThat(count("unified_source_inbox")).isEqualTo(1);
            throw publicationFailure;
          },
          () -> {
            assertThat(count("unified_instrument_latest")).isEqualTo(1);
            throw ackFailure;
          }))
          .isSameAs(ackFailure)
          .satisfies(failed -> assertThat(failed.getSuppressed())
              .containsExactly(publicationFailure));
      assertThat(count("unified_source_inbox")).isEqualTo(1);
      assertThat(count("unified_order_book_entries")).isEqualTo(1);
      assertThat(latest().getInstrumentSequence()).isEqualTo(1);

      final var replay = delivery.deliver(record,
          ignored -> {
            throw new AssertionError("A physical replay cannot republish a visible update");
          }, () -> {});
      assertThat(replay.outcome()).isEqualTo(JdbcUnifiedSourceLedger.Outcome.PHYSICAL_REPLAY);
      assertThat(replay.visibleSnapshot()).isEmpty();
    }

    @Test
    void sourceDeliveryRejectsPreCommitSnapshotFailureWithoutAcknowledging()
        throws Exception {
      jdbc.execute("ALTER TABLE unified_market_data.unified_instrument_latest "
          + "ADD CONSTRAINT reject_new_snapshot CHECK (instrument_sequence < 1)");
      final var delivered = new AtomicBoolean();
      final var event = rested(COMMAND_ID, ORDER_ID, 100, 105_000);
      final var delivery = new UnifiedSourceDelivery(database, generation, application);
      assertThatThrownBy(() -> delivery.deliver(originalKafkaRecord(event, 0),
          () -> delivered.set(true))).isInstanceOf(SQLException.class)
          .extracting(failure -> ((SQLException) failure).getSQLState())
          .isEqualTo("23514");
      assertThat(delivered).isFalse();
      assertThat(count("unified_source_inbox")).isZero();
      assertThat(count("unified_order_book_entries")).isZero();
      assertThat(count("unified_instrument_latest")).isZero();
      jdbc.execute("ALTER TABLE unified_market_data.unified_instrument_latest "
          + "DROP CONSTRAINT reject_new_snapshot");
      assertThat(delivery.deliver(originalKafkaRecord(event, 0), () -> delivered.set(true))
          .outcome()).isEqualTo(JdbcUnifiedSourceLedger.Outcome.APPENDED);
      assertThat(delivered).isTrue();
    }

    @Test
    void sourceDeliveryTimesOutOnContendedProgressLockWithoutAcknowledging()
        throws Exception {
      final var event = rested(COMMAND_ID, ORDER_ID, 100, 105_000);
      final var record = originalKafkaRecord(event, 0);
      final var delivery = new UnifiedSourceDelivery(database, generation, application);
      final var acknowledged = new AtomicBoolean();
      try (var blocker = transaction()) {
        try (var sql = blocker.createStatement();
            var held = sql.executeQuery(
                "SELECT generation_id FROM unified_market_data.unified_partition_progress "
                    + "WHERE partition_id=0 FOR UPDATE")) {
          if (!held.next()) {
            throw new AssertionError("Expected a PostgreSQL result row");
          }
        }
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
                .isInstanceOf(SQLException.class)
                .extracting(failure -> ((SQLException) failure).getSQLState())
                .isEqualTo("55P03");
            assertThat(acknowledged).isFalse();
            assertThat(count("unified_source_inbox")).isZero();
          } finally {
            watchdog.cancel(false);
          }
        } finally {
          release.shutdownNow();
        }
        blocker.rollback();
      }
      assertThat(delivery.deliver(record, () -> acknowledged.set(true))
          .outcome()).isEqualTo(JdbcUnifiedSourceLedger.Outcome.APPENDED);
      assertThat(acknowledged).isTrue();
    }
  }

  @Nested
  class CommittedSnapshotBootstrap {
    @Test
    void committedBootstrapReadsExactLatestAndRejectsCorruptSourceMetadata()
        throws Exception {
      final var reader = new UnifiedCommittedSnapshots(database, generation);
      assertThat(reader.load()).isEmpty();
      final var committed = applyRested(rested(COMMAND_ID, ORDER_ID, 100, 105_000), 0)
          .visibleSnapshot().orElseThrow();
      assertThat(reader.load()).containsExactly(committed);
      jdbc.update("UPDATE unified_market_data.unified_instrument_latest "
          + "SET source_offset_value = source_offset_value + 1");
      assertThatThrownBy(reader::load)
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("source");
    }

    @Test
    void committedBootstrapTimesOutInsteadOfHoldingSubscriberOnBlockedTable()
        throws Exception {
      try (var blocker = transaction(); var statement = blocker.createStatement()) {
        statement.execute("LOCK TABLE unified_market_data.unified_instrument_latest "
            + "IN ACCESS EXCLUSIVE MODE");
        final var reader = new UnifiedCommittedSnapshots(database, generation);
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
            assertThatThrownBy(reader::load)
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
            .setTradeId(ByteString.copyFrom(MatchingEventIdentityV1.tradeId(
                SESSION, PARTITION, command, 0)))
            .setInstrument(VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2330"))
            .setMaker(maker).setTaker(taker).setAggressorSide(Side.SIDE_SELL)
            .setQuantityShares(quantity).setPriceUnits(105_000))
        .build();
  }

  private MatchingEvent rested(
      String commandId, String orderId, long leaves, long price) {
    return rested(commandId, orderId, leaves, price, Side.SIDE_BUY);
  }

  private MatchingEvent rested(
      String commandId, String orderId, long leaves, long price, Side side) {
    return MatchingEvent.newBuilder()
        .setSchemaVersion(1).setIdentityVersion(1)
        .setEventId(ByteString.copyFrom(MatchingEventIdentityV1.eventId(
            SESSION, PARTITION, UUID.fromString(commandId), 0)))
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
            .setSide(side).setRestingPriceUnits(price).setLeavesQuantityShares(leaves))
        .build();
  }

  private UnifiedBookApplication.ApplyResult applyRested(
      MatchingEvent event, long kafkaOffset) throws Exception {
    final var source = application.validate(
        event.getEventId().toByteArray(), event.toByteArray(), PARTITION,
        kafkaOffset, OBSERVED_AT + kafkaOffset, generation);
    try (var transaction = transaction()) {
      final var result = application.apply(transaction, source);
      transaction.commit();
      return result;
    }
  }

  private MarketDataSnapshot latest() throws Exception {
    return MarketDataSnapshot.parseFrom(jdbc.queryForObject(
        "SELECT snapshot_payload FROM unified_market_data.unified_instrument_latest",
        byte[].class));
  }

  private Connection transaction() throws SQLException {
    final var connection = database.getConnection();
    connection.setAutoCommit(false);
    return connection;
  }

  private long count(String table) {
    return Objects.requireNonNull(jdbc.queryForObject(
        "SELECT count(*) FROM unified_market_data." + table, Long.class),
        "PostgreSQL count query must return a row");
  }
}
