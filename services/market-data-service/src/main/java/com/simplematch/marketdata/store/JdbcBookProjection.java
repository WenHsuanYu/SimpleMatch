package com.simplematch.marketdata.store;

import com.simplematch.contracts.DeterministicTextIdentity;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.marketdata.store.BookSnapshot.BookDepth;
import com.simplematch.marketdata.store.BookSnapshot.Instrument;
import com.simplematch.marketdata.store.BookSnapshot.SnapshotHeader;
import com.simplematch.marketdata.store.BookSnapshot.SourcePosition;
import com.simplematch.marketdata.store.BookSnapshot.TradeActivity;
import com.simplematch.marketdata.store.JdbcSourceLedger.SourceRecord;
import com.simplematch.proto.v1.matching.MatchingEvent;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.HexFormat;
import java.util.Optional;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;

/**
 * Applies a validated Book and daily-statistics transition in the same PostgreSQL transaction as
 * the source ledger, computing top-5 depth, total depth, and daily statistics in memory.
 */
final class JdbcBookProjection {
  private JdbcBookProjection() {}

  static Optional<BookSnapshot> apply(
      Connection transaction,
      SourceRecord source,
      FinalMatchingEventEnvelope envelope,
      InMemoryOrderBook memoryBook) throws SQLException {
    try {
      memoryBook.ensureHydrated(transaction, source);
      final Instrument instrument = instrumentOf(envelope.event());
      final BookSnapshot previous = memoryBook.latestSnapshot(instrument);
      if (!applyMutation(transaction, source, envelope, memoryBook)) {
        memoryBook.recordNonVisibleApplied(source);
        return Optional.empty();
      }
      final BookSnapshot snapshot = completeSnapshot(
          source, envelope, previous, memoryBook.depth(instrument));
      writeLatest(transaction, source, snapshot);
      memoryBook.recordApplied(source, snapshot);
      return Optional.of(snapshot);
    } catch (SQLException | RuntimeException failure) {
      memoryBook.invalidate();
      throw failure;
    }
  }

  private static Instrument instrumentOf(MatchingEvent event) {
    final var wire = switch (event.getEventCase()) {
      case TRADE_EXECUTED -> event.getTradeExecuted().getInstrument();
      case ORDER_RESTED -> event.getOrderRested().getInstrument();
      case ORDER_CANCELLED -> event.getOrderCancelled().getInstrument();
      case ORDER_EXPIRED -> event.getOrderExpired().getInstrument();
      default -> throw new IllegalArgumentException("Unsupported Matching Book event");
    };
    return new Instrument(wire.getVenueMic(), wire.getSymbol());
  }

  private static boolean applyMutation(
      Connection transaction,
      SourceRecord source,
      FinalMatchingEventEnvelope envelope,
      InMemoryOrderBook memoryBook) throws SQLException {
    final var event = envelope.event();
    final Instrument instrument = instrumentOf(event);
    switch (event.getEventCase()) {
      case TRADE_EXECUTED -> {
        final var trade = event.getTradeExecuted();
        JdbcBookMutation.applyTrade(transaction, source, trade, envelope.eventIdBytes());
        JdbcTradeHistoryStore.insertTrade(transaction, source, event);
        memoryBook.applyTrade(instrument, trade);
      }
      case ORDER_RESTED -> {
        final var rested = event.getOrderRested();
        JdbcBookMutation.insertRestingOrder(transaction, source, rested, envelope.eventIdBytes());
        memoryBook.insertRestingOrder(instrument, rested);
      }
      case ORDER_CANCELLED -> {
        final var cancelled = event.getOrderCancelled();
        if (!JdbcTerminalOrderBook.apply(transaction, source, cancelled)) {
          return false;
        }
        memoryBook.removeTerminalOrder(instrument, cancelled);
      }
      case ORDER_EXPIRED -> {
        final var expired = event.getOrderExpired();
        if (!JdbcTerminalOrderBook.apply(transaction, source, expired)) {
          return false;
        }
        memoryBook.removeTerminalOrder(instrument, expired);
      }
      default -> throw new IllegalArgumentException("Unsupported Matching Book event");
    }
    return true;
  }

  private static BookSnapshot completeSnapshot(
      SourceRecord source,
      FinalMatchingEventEnvelope envelope,
      BookSnapshot previous,
      BookDepth depth) {
    final Instrument instrument = instrumentOf(envelope.event());
    final long sequence = previous == null ? 1L
        : Math.addExact(previous.instrumentSequence(), 1L);
    TradeActivity trades = previous == null ? TradeActivity.EMPTY : previous.trades();
    if (envelope.event().hasTradeExecuted()) {
      final var trade = envelope.event().getTradeExecuted();
      trades = trades.recordTrade(
          trade.getPriceUnits(), trade.getQuantityShares(), trade.getExecutedAtUnixMs());
    }
    final var position = new SourcePosition(
        source.partition(), source.offset(), source.observedAtUnixMs());
    final var header = new SnapshotHeader(
        HexFormat.of().formatHex(DeterministicTextIdentity.sha256(
            "market-data-snapshot-v1", envelope.eventIdHex(),
            instrument.venueMic(), instrument.symbol())),
        envelope.eventIdHex(),
        envelope.event().getTradingSessionId(),
        sequence,
        position);
    return new BookSnapshot(header, instrument, depth, trades);
  }

  private static void writeLatest(
      Connection transaction, SourceRecord source, BookSnapshot snapshot) {
    final int updated =
        JdbcClient.create(new SingleConnectionDataSource(transaction, true))
            .sql(
                """
                INSERT INTO market_data.market_data_instrument_latest (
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
                WHERE market_data_instrument_latest.generation_id=EXCLUDED.generation_id
                  AND market_data_instrument_latest.instrument_sequence=
                      EXCLUDED.instrument_sequence - 1
                """)
            .params(
                snapshot.instrument().venueMic(),
                snapshot.instrument().symbol(),
                snapshot.instrumentSequence(),
                ProtobufBookSnapshotCodec.toBytes(snapshot),
                source.eventId(),
                source.partition(),
                source.offset(),
                source.generation().id(),
                source.observedAtUnixMs())
            .update();
    if (updated != 1) {
      throw new IllegalStateException("Latest Snapshot generation or sequence is fenced");
    }
  }
}
