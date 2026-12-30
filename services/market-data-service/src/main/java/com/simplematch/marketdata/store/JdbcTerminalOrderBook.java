package com.simplematch.marketdata.store;

import com.simplematch.marketdata.store.JdbcSourceLedger.SourceRecord;
import com.simplematch.proto.v1.matching.OrderTerminal;
import java.sql.Connection;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;

/** Reconciles durable cancellations and unbooked IOC/FOK terminal events fail-closed. */
final class JdbcTerminalOrderBook {
  private static final String DELETE_TERMINAL_ORDER =
      """
      DELETE FROM market_data.market_data_order_book_entries
      WHERE order_id=? AND account_id=? AND generation_id=?
        AND venue_mic=? AND symbol=? AND side=? AND leaves_quantity_shares=?
      """;

  private JdbcTerminalOrderBook() {}

  static boolean apply(Connection transaction, SourceRecord source, OrderTerminal terminal) {
    return switch (terminal.getReason()) {
      case CANCELLATION_REASON_USER_REQUEST, CANCELLATION_REASON_SESSION_EXPIRED -> {
        deleteRestingOrder(transaction, source, terminal);
        yield true;
      }
      case CANCELLATION_REASON_IOC_REMAINDER, CANCELLATION_REASON_FOK_NOT_FILLED -> {
        requireNoRestingOrder(transaction, terminal);
        yield false;
      }
      default -> throw new IllegalStateException("Unsupported terminal cancellation reason");
    };
  }

  private static void deleteRestingOrder(
      Connection transaction, SourceRecord source, OrderTerminal terminal) {
    final int deleted =
        JdbcClient.create(new SingleConnectionDataSource(transaction, true))
            .sql(DELETE_TERMINAL_ORDER)
            .params(
                UUID.fromString(terminal.getOrderId()),
                UUID.fromString(terminal.getAccountId()),
                source.generation().id(),
                terminal.getInstrument().getVenueMic(),
                terminal.getInstrument().getSymbol(),
                JdbcBookMutation.sideCode(terminal.getSide()),
                terminal.getLeavesQuantityShares())
            .update();
    if (deleted != 1) {
      throw new IllegalStateException(
          "Terminal order is absent or inconsistent with durable Book");
    }
  }

  private static void requireNoRestingOrder(Connection transaction, OrderTerminal terminal) {
    final boolean exists =
        JdbcClient.create(new SingleConnectionDataSource(transaction, true))
            .sql("SELECT 1 FROM market_data.market_data_order_book_entries WHERE order_id=?")
            .param(UUID.fromString(terminal.getOrderId()))
            .query(Integer.class)
            .optional()
            .isPresent();
    if (exists) {
      throw new IllegalStateException("Unrested taker terminal matches a durable Book order");
    }
  }
}
