package com.simplematch.tradeledger.store;

import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Stores Trade Ledger's rebuildable current-order projection with PostgreSQL upserts.
 */
final class JdbcOrderProjectionStore {
  private final JdbcTemplate jdbcTemplate;

  JdbcOrderProjectionStore(JdbcTemplate jdbcTemplate) {
    this.jdbcTemplate = jdbcTemplate;
  }

  void upsert(byte[] eventId, MatchingOrderProjection projection) {
    final Object[] arguments = {
      UUID.fromString(projection.orderId()),
      UUID.fromString(projection.accountId()),
      projection.instrument().venueMic(),
      projection.instrument().symbol(),
      MatchingEventSqlValues.sideCode(projection.side()),
      projection.status(),
      projection.quantities().cumulativeShares(),
      projection.quantities().leavesShares(),
      eventId
    };
    jdbcTemplate.update(
        """
        INSERT INTO persistence.matching_order_projections (
          order_id, account_id, venue_mic, symbol, side, status, cumulative_quantity_shares,
          leaves_quantity_shares, last_event_id
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (order_id) DO UPDATE SET
          account_id = EXCLUDED.account_id,
          venue_mic = EXCLUDED.venue_mic,
          symbol = EXCLUDED.symbol,
          side = EXCLUDED.side,
          status = EXCLUDED.status,
          cumulative_quantity_shares = EXCLUDED.cumulative_quantity_shares,
          leaves_quantity_shares = EXCLUDED.leaves_quantity_shares,
          last_event_id = EXCLUDED.last_event_id
        """,
        arguments);
  }
}
