package com.simplematch.unifiedmarketdata.store;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.UUID;

/** Existing partition-zero progress is the global transaction mutex for all five owners. */
final class UnifiedSourceWriterLock {
  private UnifiedSourceWriterLock() {}

  /** Writers must acquire their PostgreSQL snapshot after this row lock becomes available. */
  static void requireReadCommitted(Connection transaction) throws SQLException {
    if (transaction.getTransactionIsolation() != Connection.TRANSACTION_READ_COMMITTED) {
      throw new IllegalArgumentException("Unified source writer requires READ COMMITTED");
    }
  }

  /** Locks an already pinned generation's progress; missing progress always fails closed. */
  static UUID lock(Connection transaction) throws SQLException {
    try (var sql = transaction.prepareStatement(
        """
        SELECT generation_id FROM unified_market_data.unified_partition_progress
        WHERE partition_id=0 FOR UPDATE
        """);
        var rows = sql.executeQuery()) {
      if (!rows.next()) {
        throw new IllegalStateException(
            "Unified source generation is not verified or partition zero progress is missing");
      }
      return rows.getObject(1, UUID.class);
    }
  }
}
