package com.simplematch.tradingquery.store;

import org.springframework.jdbc.core.JdbcOperations;

/** Applies pre-parsed, ordered daily buy-limit snapshots from the Account authority. */
final class JdbcAccountCapacityProjection {
  private JdbcAccountCapacityProjection() {}

  static void project(
      JdbcOperations jdbc, ValidatedAccountLifecycleEvent validated, ProjectionSource source) {
    final var capacity = validated.capacity();
    final int changed = jdbc.update(
        """
        INSERT INTO query_service.account_capacity_read_model
          (account_id, trading_day, revision, approved_notional, reserved_notional,
           utilized_notional, available_notional, source_event_id, source_topic,
           source_partition_id, source_updated_at_unix_ms)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (account_id, trading_day) DO UPDATE SET
          revision = EXCLUDED.revision, approved_notional = EXCLUDED.approved_notional,
          reserved_notional = EXCLUDED.reserved_notional,
          utilized_notional = EXCLUDED.utilized_notional,
          available_notional = EXCLUDED.available_notional,
          source_event_id = EXCLUDED.source_event_id,
          source_updated_at_unix_ms = EXCLUDED.source_updated_at_unix_ms
        WHERE account_capacity_read_model.revision = EXCLUDED.revision - 1
          AND account_capacity_read_model.source_topic = EXCLUDED.source_topic
          AND account_capacity_read_model.source_partition_id = EXCLUDED.source_partition_id
        """,
        validated.accountId(),
        capacity.tradingDay(),
        capacity.revision(),
        capacity.notionals().approved(),
        capacity.notionals().reserved(),
        capacity.notionals().utilized(),
        capacity.notionals().available(),
        validated.eventId(),
        source.topic(),
        source.partition(),
        capacity.createdAtUnixMs());
    if (changed != 1) {
      throw new IllegalStateException("Account capacity revision or source is inconsistent");
    }
  }
}
