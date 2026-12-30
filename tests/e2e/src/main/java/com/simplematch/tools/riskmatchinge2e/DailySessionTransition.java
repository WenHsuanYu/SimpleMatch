package com.simplematch.tools.riskmatchinge2e;

import com.simplematch.tools.riskmatchinge2e.TradingSessionFinalizationVerifier.VerifiedFinalization;
import java.sql.Connection;
import java.util.List;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Safely retires completed-session consumer checkpoints, Query transport inbox, and prior-day
 * current-day order projections after #381 finalization and listener quiescence (#383).
 *
 * <p>Permanent business tables ({@code persistence.trades}, {@code persistence.order_fills},
 * {@code query_service.execution_read_model}, {@code account_service.account_limits/positions/
 * reservations}, {@code quickfix_gateway.fix_command_intents/fix_delivery_intents}, and
 * {@code market_data.market_data_trades/completed_days}) are never deleted.
 */
public final class DailySessionTransition {
  private DailySessionTransition() {}

  /**
   * Proves zero active Kafka consumer-group members across all session listeners (including
   * {@code trading-query-projection}) before retiring completed-session transport state (#383).
   */
  public static void retireCompletedSessionTransportState(
      String bootstrapServers, Connection maintenancePg, VerifiedFinalization finalization)
      throws Exception {
    if (bootstrapServers == null || bootstrapServers.isBlank()) {
      throw new IllegalArgumentException("bootstrapServers must not be blank");
    }
    final Properties props = new Properties();
    props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
    try (Admin admin = Admin.create(props)) {
      DailySourceRotation.requireConsumerGroupsQuiesced(
          admin, DailySourceRotation.SESSION_CONSUMER_GROUPS);
    }
    retireCompletedSessionTransportState(maintenancePg, finalization);
  }

  /**
   * Retires completed-session transport checkpoints, {@code query_service.projection_inbox}, and
   * completed-day {@code query_service.order_read_model} atomically in one transaction.
   *
   * <p>Callers must quiesce old consumer listeners before invoking this transition so no stale
   * callback can write under the retired source pin or race against the fresh Day-2 pin.
   */
  public static void retireCompletedSessionTransportState(
      Connection maintenancePg, VerifiedFinalization finalization) {
    Objects.requireNonNull(maintenancePg, "maintenancePg");
    Objects.requireNonNull(finalization, "finalization");
    final var ds = new SingleConnectionDataSource(maintenancePg, true);
    final JdbcClient db = JdbcClient.create(ds);
    requireNonRuntimePrincipal(db);

    new TransactionTemplate(new DataSourceTransactionManager(ds)).executeWithoutResult(status -> {
      lockAndVerifyQuiescedProgress(db, finalization);
      requireZeroUnresolvedState(db, finalization);

      // Retire only completed-day transport progress, Query transport inbox (preventing Day-2
      // offset-0 uniqueness collisions), and current-day-only order_read_model rows.
      for (String sql :
          List.of(
              "DELETE FROM persistence.matching_consumer_progress",
              "DELETE FROM account_service.matching_event_consumer_progress",
              "DELETE FROM quickfix_gateway.matching_consumer_progress",
              "DELETE FROM query_service.projection_checkpoint",
              "DELETE FROM query_service.projection_inbox")) {
        db.sql(sql).update();
      }
      db.sql("DELETE FROM query_service.order_read_model WHERE trading_day = ?")
          .param(finalization.tradingDay())
          .update();
    });
  }

  private static void lockAndVerifyQuiescedProgress(
      JdbcClient db, VerifiedFinalization finalization) {
    final String expectedTopicId = finalization.eventsTopicId();
    for (String table :
        List.of(
            "persistence.matching_consumer_progress",
            "account_service.matching_event_consumer_progress",
            "quickfix_gateway.matching_consumer_progress")) {
      final AtomicInteger count = new AtomicInteger();
      db.sql("SELECT partition_id, source_topic_id FROM " + table
              + " ORDER BY partition_id FOR UPDATE")
          .query(rs -> {
            if (!expectedTopicId.equals(rs.getString(2))) {
              throw new IllegalStateException(
                  "Refusing session transition: " + table + " partition " + rs.getInt(1)
                      + " is pinned to " + rs.getString(2) + " instead of " + expectedTopicId);
            }
            count.incrementAndGet();
          });
      if (count.get() != finalization.matchingEventsBoundaries().size()) {
        throw new IllegalStateException(
            "Refusing session transition: " + table + " does not cover all finalized partitions");
      }
    }

    final AtomicInteger matchingCount = new AtomicInteger();
    db.sql(
            """
            SELECT source_topic, partition_id, recovery_state, source_topic_id
            FROM query_service.projection_checkpoint
            ORDER BY source_topic, partition_id
            FOR UPDATE
            """)
        .query(rs -> {
          final String topic = rs.getString(1);
          final int partition = rs.getInt(2);
          final String state = rs.getString(3);
          final String topicId = rs.getString(4);
          if (!"READY".equals(state)) {
            throw new IllegalStateException(
                "Refusing session transition: Trading Query checkpoint " + topic + "-" + partition
                    + " is in state " + state);
          }
          if ("matching.events".equals(topic)) {
            if (!expectedTopicId.equals(topicId)) {
              throw new IllegalStateException(
                  "Refusing session transition: Trading Query matching.events partition "
                      + partition + " is pinned to " + topicId + " instead of " + expectedTopicId);
            }
            matchingCount.incrementAndGet();
          }
        });
    if (matchingCount.get() != finalization.matchingEventsBoundaries().size()) {
      throw new IllegalStateException(
          "Refusing session transition: Trading Query matching.events checkpoints incomplete");
    }
  }

  private static void requireZeroUnresolvedState(
      JdbcClient db, VerifiedFinalization finalization) {
    requireZero(
        db,
        "SELECT COUNT(*) FROM risk_service.admission_journal WHERE state = 'PENDING'",
        "Risk has unresolved PENDING admissions");
    requireZero(
        db,
        "SELECT COUNT(*) FROM account_service.matching_event_consumer_quarantines "
            + "WHERE status = 'QUARANTINED'",
        "Account has active quarantined events");
    requireZero(
        db,
        "SELECT COUNT(*) FROM persistence.matching_consumer_quarantines "
            + "WHERE status = 'QUARANTINED'",
        "Trade Ledger has active quarantined events");
    requireZero(
        db,
        "SELECT COUNT(*) FROM quickfix_gateway.matching_consumer_quarantines "
            + "WHERE status = 'QUARANTINED'",
        "Gateway has active quarantined events");
    if (db.sql(
            """
            SELECT COUNT(*) FROM account_service.account_reservations
            WHERE trading_day = ? AND status = 'RESERVATION_STATUS_ACCEPTED'
            """)
        .param(finalization.tradingDay())
        .query(Long.class)
        .single() > 0L) {
      throw new IllegalStateException(
          "Refusing session transition: unresolved ACCEPTED reservations remain for "
              + finalization.tradingDay());
    }
    if (db.sql(
            """
            SELECT COUNT(*) FROM quickfix_gateway.fix_command_intents
            WHERE trading_day = ? AND state IN ('UNKNOWN', 'PENDING')
            """)
        .param(finalization.tradingDay())
        .query(Long.class)
        .single() > 0L) {
      throw new IllegalStateException(
          "Refusing session transition: unresolved FIX intents remain for "
              + finalization.tradingDay());
    }
  }

  private static void requireNonRuntimePrincipal(JdbcClient db) {
    final boolean allowed =
        db.sql("SELECT session_user, current_user")
            .query((rs, rowNum) ->
                !rs.getString(1).endsWith("_runtime") && !rs.getString(2).endsWith("_runtime"))
            .optional()
            .orElse(false);
    if (!allowed) {
      throw new IllegalStateException(
          "Non-runtime maintenance principal is required for session transition");
    }
  }

  private static void requireZero(JdbcClient db, String sql, String message) {
    if (db.sql(sql).query(Long.class).single() > 0L) {
      throw new IllegalStateException("Refusing session transition: " + message);
    }
  }
}
