package com.simplematch.unifiedmarketdata.store;

import com.simplematch.contracts.common.v2.Side;
import com.simplematch.contracts.matching.runtime.v1.OrderRested;
import com.simplematch.contracts.matching.runtime.v1.TradeExecuted;
import com.simplematch.unifiedmarketdata.store.JdbcUnifiedSourceLedger.SourceRecord;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.UUID;

/** Applies maker and resting-order SQL with source generation and identity fencing. */
final class JdbcUnifiedBookMutation {
  private static final String DELETE_FILLED_MAKER =
      """
      DELETE FROM unified_market_data.unified_order_book_entries
      WHERE order_id=? AND account_id=? AND generation_id=?
        AND venue_mic=? AND symbol=? AND side=?
        AND price_units=? AND leaves_quantity_shares=?
      """;
  private static final String UPDATE_PARTIAL_MAKER =
      """
      UPDATE unified_market_data.unified_order_book_entries
      SET leaves_quantity_shares=?, last_event_id=?
      WHERE order_id=? AND account_id=? AND generation_id=?
        AND venue_mic=? AND symbol=? AND side=?
        AND price_units=? AND leaves_quantity_shares=?
      """;

  private JdbcUnifiedBookMutation() {}

  static void applyTrade(Connection transaction, SourceRecord source,
      TradeExecuted trade, byte[] eventId) throws SQLException {
    final var maker = trade.getMaker();
    final long resultingLeaves = maker.getLeavesQuantityShares();
    // A maker is already resident in this generation; the taker never enters here.
    try (var sql = transaction.prepareStatement(
        resultingLeaves == 0 ? DELETE_FILLED_MAKER : UPDATE_PARTIAL_MAKER)) {
      int index = 1;
      if (resultingLeaves != 0) {
        sql.setLong(index++, resultingLeaves);
        sql.setBytes(index++, eventId);
      }
      sql.setObject(index++, UUID.fromString(maker.getOrderId()));
      sql.setObject(index++, UUID.fromString(maker.getAccountId()));
      sql.setObject(index++, source.generation().id());
      sql.setString(index++, trade.getInstrument().getVenueMic());
      sql.setString(index++, trade.getInstrument().getSymbol());
      sql.setString(index++, sideCode(maker.getSide()));
      sql.setLong(index++, trade.getPriceUnits());
      sql.setLong(index, Math.addExact(resultingLeaves, trade.getQuantityShares()));
      if (sql.executeUpdate() != 1) {
        throw new IllegalStateException("Trade maker is absent or inconsistent with durable Book");
      }
    }
  }

  static void insertRestingOrder(
      Connection transaction, SourceRecord source, OrderRested rested, byte[] eventId)
      throws SQLException {
    try (var sql = transaction.prepareStatement(
        """
        INSERT INTO unified_market_data.unified_order_book_entries (
          order_id, account_id, generation_id, venue_mic, symbol, side,
          price_units, leaves_quantity_shares, last_event_id
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """)) {
      sql.setObject(1, UUID.fromString(rested.getOrderId()));
      sql.setObject(2, UUID.fromString(rested.getAccountId()));
      sql.setObject(3, source.generation().id());
      sql.setString(4, rested.getInstrument().getVenueMic());
      sql.setString(5, rested.getInstrument().getSymbol());
      sql.setString(6, sideCode(rested.getSide()));
      sql.setLong(7, rested.getRestingPriceUnits());
      sql.setLong(8, rested.getLeavesQuantityShares());
      sql.setBytes(9, eventId);
      if (sql.executeUpdate() != 1) {
        throw new IllegalStateException("Resting order did not enter the durable Book");
      }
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
