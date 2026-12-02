package com.simplematch.unifiedmarketdata.store;

import com.google.protobuf.InvalidProtocolBufferException;
import com.simplematch.contracts.DeterministicTextIdentity;
import com.simplematch.contracts.common.v2.Side;
import com.simplematch.contracts.marketdata.runtime.v1.MarketDataSnapshot;
import com.simplematch.contracts.marketdata.runtime.v1.PriceLevel;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.unifiedmarketdata.store.JdbcUnifiedSourceLedger.SourceRecord;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Applies a validated Book transition in the same transaction as the source ledger. */
final class JdbcUnifiedBookProjection {
  private JdbcUnifiedBookProjection() {}

  static Optional<MarketDataSnapshot> apply(Connection transaction, SourceRecord source,
      FinalMatchingEventEnvelope envelope) throws SQLException {
    final var event = envelope.event();
    final boolean isTrade = event.hasTradeExecuted();
    final var instrument = switch (event.getEventCase()) {
      case TRADE_EXECUTED -> event.getTradeExecuted().getInstrument();
      case ORDER_RESTED -> event.getOrderRested().getInstrument();
      case ORDER_CANCELLED -> event.getOrderCancelled().getInstrument();
      case ORDER_EXPIRED -> event.getOrderExpired().getInstrument();
      default -> throw new IllegalArgumentException("Unsupported Matching Book event");
    };
    final String venue = instrument.getVenueMic();
    final String symbol = instrument.getSymbol();
    final MarketDataSnapshot previous = readLatest(transaction, source, venue, symbol);
    if (!applyMutation(transaction, source, envelope)) {
      return Optional.empty();
    }
    final List<PriceLevel> bids = topFive(transaction, venue, symbol, Side.SIDE_BUY);
    final List<PriceLevel> asks = topFive(transaction, venue, symbol, Side.SIDE_SELL);
    if (!visibleChange(isTrade, previous, bids, asks)) {
      // An order below the fifth price level still belongs to the durable full Book,
      // without an observable public version or publication.
      return Optional.empty();
    }
    final MarketDataSnapshot snapshot =
        completeSnapshot(source, envelope, previous, venue, symbol, bids, asks);
    writeLatest(transaction, source, snapshot);
    return Optional.of(snapshot);
  }

  private static boolean visibleChange(boolean isTrade, MarketDataSnapshot previous,
      List<PriceLevel> bids, List<PriceLevel> asks) {
    return isTrade || previous == null || !previous.getBidsList().equals(bids)
        || !previous.getAsksList().equals(asks);
  }

  private static boolean applyMutation(Connection transaction, SourceRecord source,
      FinalMatchingEventEnvelope envelope) throws SQLException {
    final var event = envelope.event();
    switch (event.getEventCase()) {
      case TRADE_EXECUTED ->
          JdbcUnifiedBookMutation.applyTrade(
              transaction, source, event.getTradeExecuted(), envelope.eventIdBytes());
      case ORDER_RESTED ->
          JdbcUnifiedBookMutation.insertRestingOrder(
              transaction, source, event.getOrderRested(), envelope.eventIdBytes());
      case ORDER_CANCELLED -> {
        return JdbcUnifiedTerminalBook.apply(
            transaction, source, event.getOrderCancelled(), false);
      }
      case ORDER_EXPIRED -> {
        return JdbcUnifiedTerminalBook.apply(
            transaction, source, event.getOrderExpired(), true);
      }
      default -> throw new IllegalArgumentException("Unsupported Matching Book event");
    }
    return true;
  }

  private static List<PriceLevel> topFive(
      Connection transaction, String venue, String symbol, Side side) throws SQLException {
    final String order = side == Side.SIDE_BUY ? "DESC" : "ASC";
    final List<PriceLevel> result = new ArrayList<>(5);
    try (var sql = transaction.prepareStatement(
        """
        SELECT price_units, SUM(leaves_quantity_shares)
        FROM unified_market_data.unified_order_book_entries
        WHERE venue_mic=? AND symbol=? AND side=?
        GROUP BY price_units
        ORDER BY price_units
        """ + order + " LIMIT 5")) {
      sql.setString(1, venue);
      sql.setString(2, symbol);
      sql.setString(3, JdbcUnifiedBookMutation.sideCode(side));
      try (var rows = sql.executeQuery()) {
        while (rows.next()) {
          result.add(PriceLevel.newBuilder()
              .setPriceUnits(rows.getLong(1))
              .setQuantityShares(rows.getBigDecimal(2).longValueExact())
              .build());
        }
      }
    }
    return List.copyOf(result);
  }

  private static MarketDataSnapshot readLatest(
      Connection transaction, SourceRecord source, String venue, String symbol)
      throws SQLException {
    try (var sql = transaction.prepareStatement(
        """
        SELECT instrument_sequence, snapshot_payload, generation_id
        FROM unified_market_data.unified_instrument_latest
        WHERE venue_mic=? AND symbol=?
        """)) {
      sql.setString(1, venue);
      sql.setString(2, symbol);
      try (var rows = sql.executeQuery()) {
        if (!rows.next()) {
          return null;
        }
        if (!source.generation().id().equals(rows.getObject(3, UUID.class))) {
          throw new IllegalStateException("Latest Snapshot belongs to a stale generation");
        }
        final MarketDataSnapshot previous;
        try {
          previous = MarketDataSnapshot.parseFrom(rows.getBytes(2));
        } catch (InvalidProtocolBufferException invalid) {
          throw new IllegalStateException("The durable latest Snapshot is invalid", invalid);
        }
        requireLatestIdentity(source, previous, rows.getLong(1), venue, symbol);
        return previous;
      }
    }
  }

  private static void requireLatestIdentity(
      SourceRecord source, MarketDataSnapshot previous, long sequence,
      String venue, String symbol) {
    if (previous.getSchemaVersion() != 1 || !previous.getIsSnapshot()
        || sequence != previous.getInstrumentSequence()
        || !venue.equals(previous.getVenueMic()) || !symbol.equals(previous.getSymbol())
        || !source.generation().tradingSessionId().equals(previous.getTradingSessionId())) {
      throw new IllegalStateException("Latest Snapshot identity or sequence is inconsistent");
    }
  }

  private static MarketDataSnapshot completeSnapshot(
      SourceRecord source, FinalMatchingEventEnvelope envelope, MarketDataSnapshot previous,
      String venue, String symbol, List<PriceLevel> bids, List<PriceLevel> asks) {
    final long sequence = previous == null ? 1L
        : Math.addExact(previous.getInstrumentSequence(), 1L);
    final var snapshot = MarketDataSnapshot.newBuilder()
        .setSchemaVersion(1)
        .setEventId(HexFormat.of().formatHex(DeterministicTextIdentity.sha256(
            "market-data-snapshot-v1", envelope.eventIdHex(), venue, symbol)))
        .setSourceMatchingEventId(envelope.eventIdHex())
        .setTradingSessionId(envelope.event().getTradingSessionId())
        .setVenueMic(venue).setSymbol(symbol)
        .setInstrumentSequence(sequence)
        .setSourcePartitionId(source.partition())
        .setSourceKafkaOffset(source.offset())
        .setGeneratedAtUnixMs(source.observedAtUnixMs())
        .setIsSnapshot(true)
        .addAllBids(bids).addAllAsks(asks);
    if (previous != null && previous.getHasLastTrade()) {
      snapshot.setHasLastTrade(true)
          .setLastTradePriceUnits(previous.getLastTradePriceUnits())
          .setLastTradeQuantityShares(previous.getLastTradeQuantityShares());
    }
    if (envelope.event().hasTradeExecuted()) {
      final var trade = envelope.event().getTradeExecuted();
      snapshot.setHasLastTrade(true)
          .setLastTradePriceUnits(trade.getPriceUnits())
          .setLastTradeQuantityShares(trade.getQuantityShares());
    }
    return snapshot.build();
  }

  private static void writeLatest(
      Connection transaction, SourceRecord source, MarketDataSnapshot snapshot)
      throws SQLException {
    try (var sql = transaction.prepareStatement(
        """
        INSERT INTO unified_market_data.unified_instrument_latest (
          venue_mic, symbol, instrument_sequence, snapshot_payload, source_event_id,
          source_partition_id, source_offset_value, generation_id, updated_at_unix_ms
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (venue_mic, symbol) DO UPDATE SET
          instrument_sequence=EXCLUDED.instrument_sequence,
          snapshot_payload=EXCLUDED.snapshot_payload,
          source_event_id=EXCLUDED.source_event_id,
          source_partition_id=EXCLUDED.source_partition_id,
          source_offset_value=EXCLUDED.source_offset_value,
          updated_at_unix_ms=EXCLUDED.updated_at_unix_ms
        WHERE unified_instrument_latest.generation_id=EXCLUDED.generation_id
          AND unified_instrument_latest.instrument_sequence=EXCLUDED.instrument_sequence - 1
        """)) {
      sql.setString(1, snapshot.getVenueMic());
      sql.setString(2, snapshot.getSymbol());
      sql.setLong(3, snapshot.getInstrumentSequence());
      sql.setBytes(4, snapshot.toByteArray());
      sql.setBytes(5, source.eventId());
      sql.setInt(6, source.partition());
      sql.setLong(7, source.offset());
      sql.setObject(8, source.generation().id());
      sql.setLong(9, source.observedAtUnixMs());
      if (sql.executeUpdate() != 1) {
        throw new IllegalStateException("Latest Snapshot generation or sequence is fenced");
      }
    }
  }
}
