package com.simplematch.quickfixgateway.store;

import com.simplematch.quickfixgateway.fix.FixDeliveryIdentity;
import com.simplematch.quickfixgateway.fix.FixDeliveryIntent;
import com.simplematch.quickfixgateway.fix.FixDeliveryRecipient;
import com.simplematch.quickfixgateway.fix.FixDeliveryReport;
import com.simplematch.quickfixgateway.fix.FixOrderSnapshot;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import quickfix.SessionID;

/** SQL operations for durable FIX delivery-intent rows and their socket-send state. */
final class JdbcDeliveryIntentStore {
  private static final String INSERT_SQL =
      """
      INSERT INTO quickfix_gateway.fix_delivery_intents (
        event_id, recipient_order_id, delivery_index, source_partition,
        source_offset, session_id, order_id, client_order_id, symbol, side, order_quantity,
        exec_id, exec_type, ord_status, last_quantity, last_price_units, cumulative_quantity,
        leaves_quantity, average_price_units, text, transact_time_unix_ms, status,
        created_at_unix_ms
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'PENDING', ?)
      """;

  private JdbcDeliveryIntentStore() {}

  static void insertAll(JdbcTemplate jdbcTemplate, List<FixDeliveryIntent> intents) {
    if (intents.isEmpty()) {
      return;
    }
    final List<Object[]> batch = intents.stream()
        .map(JdbcDeliveryIntentStore::intentArgs)
        .toList();
    jdbcTemplate.batchUpdate(INSERT_SQL, batch);
  }

  static List<FixDeliveryIntent> findPending(JdbcClient jdbcClient, int maximumBatchSize) {
    if (maximumBatchSize <= 0) {
      throw new IllegalArgumentException("maximumBatchSize must be positive");
    }
    return jdbcClient.sql(
        """
        SELECT event_id, recipient_order_id, delivery_index, source_partition,
          source_offset, session_id, order_id, client_order_id, symbol, side, order_quantity,
          exec_id, exec_type, ord_status, last_quantity, last_price_units, cumulative_quantity,
          leaves_quantity, average_price_units, text, transact_time_unix_ms, created_at_unix_ms
        FROM quickfix_gateway.fix_delivery_intents
        WHERE status = 'PENDING'
        ORDER BY source_partition, source_offset, delivery_index
        LIMIT :limit
        """)
        .param("limit", maximumBatchSize)
        .query(JdbcDeliveryIntentStore::mapIntent)
        .list();
  }

  static boolean markSent(
      JdbcClient jdbcClient, String eventId, UUID recipientOrderId, long sentAtUnixMs) {
    return jdbcClient.sql(
        """
        UPDATE quickfix_gateway.fix_delivery_intents
        SET status = 'SENT', sent_at_unix_ms = :sentAtUnixMs
        WHERE event_id = :eventId AND recipient_order_id = :recipientOrderId AND status = 'PENDING'
        """)
        .param("sentAtUnixMs", sentAtUnixMs)
        .param("eventId", FixDeliverySqlCodec.binaryIdentity(eventId))
        .param("recipientOrderId", recipientOrderId)
        .update() == 1;
  }

  static long countPendingIntents(JdbcClient jdbcClient) {
    return jdbcClient.sql(
        "SELECT COUNT(*) FROM quickfix_gateway.fix_delivery_intents WHERE status = 'PENDING'")
        .query(Long.class)
        .single();
  }

  private static FixDeliveryIntent mapIntent(ResultSet rows, int ignored) throws SQLException {
    final var order = new FixOrderSnapshot(
        new FixOrderSnapshot.OrderId(rows.getString("order_id")),
        new FixOrderSnapshot.ClientOrderId(rows.getString("client_order_id")),
        new FixOrderSnapshot.Symbol(rows.getString("symbol")),
        FixDeliverySqlCodec.side(rows.getInt("side")),
        new FixOrderSnapshot.Quantity(Long.toString(rows.getLong("order_quantity"))));
    return new FixDeliveryIntent(
        new FixDeliveryIdentity(
            HexFormat.of().formatHex(rows.getBytes("event_id")),
            rows.getInt("delivery_index")),
        new FixDeliveryRecipient(
            rows.getObject("recipient_order_id", UUID.class),
            new SessionID(rows.getString("session_id")),
            order),
        mapReport(rows),
        rows.getInt("source_partition"),
        rows.getLong("source_offset"),
        rows.getLong("created_at_unix_ms"));
  }

  private static FixDeliveryReport mapReport(ResultSet rows) throws SQLException {
    final var header = new FixDeliveryReport.ReportHeader(
        rows.getString("exec_id"),
        rows.getString("exec_type").charAt(0),
        rows.getString("ord_status").charAt(0),
        rows.getString("text"));
    final var progress = new FixDeliveryReport.OrderProgress(
        rows.getLong("cumulative_quantity"),
        rows.getLong("leaves_quantity"),
        rows.getLong("average_price_units"));
    final Long transactTime = rows.getObject("transact_time_unix_ms", Long.class);
    final Optional<FixDeliveryReport.FillDetails> fill = transactTime == null
        ? Optional.empty()
        : Optional.of(new FixDeliveryReport.FillDetails(
            rows.getLong("last_quantity"), rows.getLong("last_price_units"), transactTime));
    return new FixDeliveryReport(header, fill, progress);
  }

  private static Object[] intentArgs(FixDeliveryIntent intent) {
    final FixDeliveryRecipient recipient = intent.recipient();
    final FixDeliveryReport report = intent.report();
    return new Object[] {
        FixDeliverySqlCodec.binaryIdentity(intent.identity().eventId()),
        recipient.orderId(),
        intent.identity().deliveryIndex(),
        intent.sourcePartition(),
        intent.sourceOffset(),
        recipient.sessionId().toString(),
        recipient.order().orderId().value(),
        recipient.order().clientOrderId().value(),
        recipient.order().symbol().value(),
        FixDeliverySqlCodec.sideCode(recipient.order().side()),
        recipient.order().quantity().shares(),
        report.executionId(),
        Character.toString(report.executionType()),
        Character.toString(report.orderStatus()),
        report.lastQuantity(),
        report.lastPriceUnits(),
        report.cumulativeQuantity(),
        report.leavesQuantity(),
        report.averagePriceUnits(),
        report.text(),
        report.transactTimeUnixMs().orElse(null),
        intent.createdAtUnixMs()
    };
  }
}
