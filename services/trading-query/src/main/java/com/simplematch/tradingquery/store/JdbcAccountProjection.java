package com.simplematch.tradingquery.store;

import org.springframework.jdbc.core.JdbcOperations;

/** Writes the latest validated Account lifecycle summary for the query read model. */
final class JdbcAccountProjection {
  private static final String INSERT_COLUMNS =
      "(account_id, lifecycle_state, reserved_notional_units, "
          + "reserved_quantity_shares, reason_code, reason_detail, source_event_id, "
          + "updated_at_unix_ms)";
  private static final String VALUES = "VALUES (?, ?, ?, ?, ?, ?, ?, ?)";

  private JdbcAccountProjection() {}

  static void project(
      JdbcOperations jdbcTemplate,
      ValidatedAccountLifecycleEvent validated,
      ProjectionPosition position) {
    final var event = validated.event();
    final Object[] values = {
      validated.accountId(),
      event.getState().name(),
      event.getReservedNotionalUnits(),
      event.getReservedQuantityShares(),
      event.getReasonCode(),
      event.getReasonDetail(),
      validated.eventId().toString(),
      position.observedAtUnixMs()
    };
    jdbcTemplate.update(
        "INSERT INTO query_service.account_summary_read_model "
            + INSERT_COLUMNS
            + " "
            + VALUES
            + " ON CONFLICT (account_id) DO UPDATE SET "
            + "lifecycle_state = EXCLUDED.lifecycle_state, "
            + "reserved_notional_units = EXCLUDED.reserved_notional_units, "
            + "reserved_quantity_shares = EXCLUDED.reserved_quantity_shares, "
            + "reason_code = EXCLUDED.reason_code, reason_detail = EXCLUDED.reason_detail, "
            + "source_event_id = EXCLUDED.source_event_id, "
            + "updated_at_unix_ms = EXCLUDED.updated_at_unix_ms",
        values);
  }
}
