package com.simplematch.marketdata.store;

import com.simplematch.marketdata.store.JdbcSourceLedger.SourceRecord;
import com.simplematch.proto.v1.Side;
import com.simplematch.proto.v1.matching.OrderRested;
import com.simplematch.proto.v1.matching.TradeExecuted;
import java.sql.Connection;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;

/** Applies maker and resting-order SQL with source generation and identity fencing. */
final class JdbcBookMutation {
  private static final String DELETE_FILLED_MAKER =
      """
      DELETE FROM market_data.market_data_order_book_entries
      WHERE order_id=? AND account_id=? AND generation_id=?
        AND venue_mic=? AND symbol=? AND side=?
        AND price_units=? AND leaves_quantity_shares=?
      """;
  private static final String UPDATE_PARTIAL_MAKER =
      """
      UPDATE market_data.market_data_order_book_entries
      SET leaves_quantity_shares=?, last_event_id=?
      WHERE order_id=? AND account_id=? AND generation_id=?
        AND venue_mic=? AND symbol=? AND side=?
        AND price_units=? AND leaves_quantity_shares=?
      """;

  private JdbcBookMutation() {}

  static void applyTrade(Connection transaction, SourceRecord source,
      TradeExecuted trade, byte[] eventId) {
    final var maker = trade.getMaker();
    final long resultingLeaves = maker.getLeavesQuantityShares();
    final long expectedPriorLeaves = Math.addExact(resultingLeaves, trade.getQuantityShares());
    final JdbcClient db = JdbcClient.create(new SingleConnectionDataSource(transaction, true));
    // A maker is already resident in this generation; the taker never enters here.
    final int updated =
        resultingLeaves == 0
            ? db.sql(DELETE_FILLED_MAKER)
                .params(
                    UUID.fromString(maker.getOrderId()),
                    UUID.fromString(maker.getAccountId()),
                    source.generation().id(),
                    trade.getInstrument().getVenueMic(),
                    trade.getInstrument().getSymbol(),
                    sideCode(maker.getSide()),
                    trade.getPriceUnits(),
                    expectedPriorLeaves)
                .update()
            : db.sql(UPDATE_PARTIAL_MAKER)
                .params(
                    resultingLeaves,
                    eventId,
                    UUID.fromString(maker.getOrderId()),
                    UUID.fromString(maker.getAccountId()),
                    source.generation().id(),
                    trade.getInstrument().getVenueMic(),
                    trade.getInstrument().getSymbol(),
                    sideCode(maker.getSide()),
                    trade.getPriceUnits(),
                    expectedPriorLeaves)
                .update();
    if (updated != 1) {
      throw new IllegalStateException("Trade maker is absent or inconsistent with durable Book");
    }
  }

  static void insertRestingOrder(
      Connection transaction, SourceRecord source, OrderRested rested, byte[] eventId) {
    final int updated =
        JdbcClient.create(new SingleConnectionDataSource(transaction, true))
            .sql(
                """
                INSERT INTO market_data.market_data_order_book_entries (
                  order_id, account_id, generation_id, venue_mic, symbol, side,
                  price_units, leaves_quantity_shares, last_event_id
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """)
            .params(
                UUID.fromString(rested.getOrderId()),
                UUID.fromString(rested.getAccountId()),
                source.generation().id(),
                rested.getInstrument().getVenueMic(),
                rested.getInstrument().getSymbol(),
                sideCode(rested.getSide()),
                rested.getRestingPriceUnits(),
                rested.getLeavesQuantityShares(),
                eventId)
            .update();
    if (updated != 1) {
      throw new IllegalStateException("Resting order did not enter the durable Book");
    }
  }

  static String sideCode(Side side) {
    return switch (side) {
      case SIDE_BUY -> "B";
      case SIDE_SELL -> "S";
      default -> throw new IllegalArgumentException("Unsupported resting order side");
    };
  }
}
