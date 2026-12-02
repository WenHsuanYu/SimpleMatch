package com.simplematch.unifiedmarketdata.store;

import com.simplematch.contracts.matching.runtime.v1.OrderTerminal;
import com.simplematch.unifiedmarketdata.store.JdbcUnifiedSourceLedger.SourceRecord;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.UUID;

/** Reconciles durable cancellations and unbooked IOC/FOK terminal events fail-closed. */
final class JdbcUnifiedTerminalBook {
  private static final String DELETE_TERMINAL_ORDER =
      """
      DELETE FROM unified_market_data.unified_order_book_entries
      WHERE order_id=? AND account_id=? AND generation_id=?
        AND venue_mic=? AND symbol=? AND side=? AND leaves_quantity_shares=?
      """;

  private JdbcUnifiedTerminalBook() {}

  static boolean apply(Connection transaction, SourceRecord source,
      OrderTerminal terminal, boolean expired) throws SQLException {
    return switch (terminal.getReason()) {
      case CANCELLATION_REASON_USER_REQUEST -> {
        requireReasonMatchesType(expired, false);
        deleteRestingOrder(transaction, source, terminal);
        yield true;
      }
      case CANCELLATION_REASON_SESSION_EXPIRED -> {
        requireReasonMatchesType(expired, true);
        deleteRestingOrder(transaction, source, terminal);
        yield true;
      }
      case CANCELLATION_REASON_IOC_REMAINDER, CANCELLATION_REASON_FOK_NOT_FILLED -> {
        requireReasonMatchesType(expired, false);
        requireNoRestingOrder(transaction, terminal);
        yield false;
      }
      default -> throw new IllegalStateException("Unsupported terminal cancellation reason");
    };
  }

  private static void requireReasonMatchesType(boolean expired, boolean expectedExpiry) {
    if (expired != expectedExpiry) {
      throw new IllegalStateException("Terminal event type and cancellation reason disagree");
    }
  }

  private static void deleteRestingOrder(Connection transaction, SourceRecord source,
      OrderTerminal terminal) throws SQLException {
    try (var sql = transaction.prepareStatement(DELETE_TERMINAL_ORDER)) {
      sql.setObject(1, UUID.fromString(terminal.getOrderId()));
      sql.setObject(2, UUID.fromString(terminal.getAccountId()));
      sql.setObject(3, source.generation().id());
      sql.setString(4, terminal.getInstrument().getVenueMic());
      sql.setString(5, terminal.getInstrument().getSymbol());
      sql.setString(6, switch (terminal.getSide()) {
        case SIDE_BUY -> "B";
        case SIDE_SELL -> "S";
        default -> throw new IllegalArgumentException("Unsupported terminal side");
      });
      sql.setLong(7, terminal.getLeavesQuantityShares());
      if (sql.executeUpdate() != 1) {
        throw new IllegalStateException(
            "Terminal order is absent or inconsistent with durable Book");
      }
    }
  }

  private static void requireNoRestingOrder(Connection transaction, OrderTerminal terminal)
      throws SQLException {
    // Matching never rests IOC/FOK taker remainders; a conflicting identity is corruption.
    try (var query = transaction.prepareStatement(
        "SELECT 1 FROM unified_market_data.unified_order_book_entries WHERE order_id=?")) {
      query.setObject(1, UUID.fromString(terminal.getOrderId()));
      try (var rows = query.executeQuery()) {
        if (rows.next()) {
          throw new IllegalStateException("Unrested taker terminal matches a durable Book order");
        }
      }
    }
  }
}
