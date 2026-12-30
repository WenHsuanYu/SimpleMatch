package com.simplematch.tradingquery.store;

import com.simplematch.tradingquery.model.QueryAccountCapacityView;
import com.simplematch.tradingquery.model.QueryAccountSummaryView;
import com.simplematch.tradingquery.model.QueryExecutionHistory;
import com.simplematch.tradingquery.model.QueryExecutionView;
import com.simplematch.tradingquery.model.QueryFreshness;
import com.simplematch.tradingquery.model.QueryOrderView;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcOperations;

/** Reads durable query projections and source freshness from PostgreSQL. */
final class JdbcProjectionReads {
  private JdbcProjectionReads() {}

  static Optional<QueryOrderView> findOrder(JdbcOperations jdbcTemplate, String orderId) {
    return jdbcTemplate
        .query(
            "SELECT order_id, account_id, venue_mic, symbol, side, state, "
                + "leaves_quantity_shares, last_event_id, updated_at_unix_ms, trading_day "
                + "FROM query_service.order_read_model WHERE order_id = ?",
            JdbcProjectionRowMappers::order,
            UUID.fromString(orderId))
        .stream()
        .findFirst();
  }

  static List<QueryExecutionView> findExecutions(JdbcOperations jdbcTemplate, String orderId) {
    return jdbcTemplate.query(
        "SELECT trade_id, order_id, account_id, venue_mic, symbol, side, "
            + "fill_quantity_shares, fill_price_units, cumulative_quantity_shares, "
            + "leaves_quantity_shares, average_price_units, source_event_id, "
            + "executed_at_unix_ms, trading_day FROM query_service.execution_read_model "
            + "WHERE order_id = ? ORDER BY executed_at_unix_ms, trade_id",
        JdbcProjectionRowMappers::execution,
        UUID.fromString(orderId));
  }

  static List<QueryExecutionView> executionHistory(
      JdbcOperations jdbcTemplate, UUID accountId, QueryExecutionHistory filter) {
    final var instrument = filter.instrument();
    final String venue = instrument == null ? null : instrument.venueMic();
    final String symbol = instrument == null ? null : instrument.symbol();
    final String side = filter.side() == null ? null : filter.side().name();
    return jdbcTemplate.query(
        """
        SELECT trade_id, order_id, account_id, venue_mic, symbol, side,
          fill_quantity_shares, fill_price_units, cumulative_quantity_shares,
          leaves_quantity_shares, average_price_units, source_event_id,
          executed_at_unix_ms, trading_day
        FROM query_service.execution_read_model
        WHERE account_id = ? AND trading_day BETWEEN ? AND ?
          AND (CAST(? AS VARCHAR) IS NULL OR venue_mic = ?)
          AND (CAST(? AS VARCHAR) IS NULL OR symbol = ?)
          AND (CAST(? AS VARCHAR) IS NULL OR side = ?)
        ORDER BY trading_day DESC, trade_id, order_id
        LIMIT ? OFFSET ?
        """, JdbcProjectionRowMappers::execution,
        accountId, filter.from(), filter.to(), venue, venue, symbol, symbol,
        side, side, filter.size(), filter.offset());
  }

  static Optional<QueryAccountSummaryView> findAccountSummary(
      JdbcOperations jdbcTemplate, String accountId) {
    return jdbcTemplate
        .query(
            "SELECT account_id, lifecycle_state, reserved_notional_units, "
                + "reserved_quantity_shares, reason_code, reason_detail, source_event_id, "
                + "updated_at_unix_ms FROM query_service.account_summary_read_model "
                + "WHERE account_id = ?",
            JdbcProjectionRowMappers::account,
            UUID.fromString(accountId))
        .stream()
        .findFirst();
  }

  static Optional<QueryAccountCapacityView> findAccountCapacity(
      JdbcOperations jdbc, UUID accountId, LocalDate day) {
    return jdbc.query(
        """
        SELECT account_id, trading_day, revision, approved_notional, reserved_notional,
          utilized_notional, available_notional, source_event_id, source_updated_at_unix_ms
        FROM query_service.account_capacity_read_model
        WHERE account_id = ? AND trading_day = ?
        """, JdbcProjectionRowMappers::capacity, accountId, day).stream().findFirst();
  }

  static QueryFreshness freshness(JdbcOperations jdbcTemplate) {
    return new QueryFreshness(
        jdbcTemplate
            .query(
                "SELECT source_topic, partition_id, last_processed_offset, recovery_state, "
                    + "updated_at_unix_ms FROM query_service.projection_checkpoint "
                    + "WHERE last_processed_offset >= 0 OR recovery_state = 'GAP_DETECTED' "
                    + "ORDER BY source_topic, partition_id",
                JdbcProjectionRowMappers::freshness)
            .stream()
            .toList());
  }
}
