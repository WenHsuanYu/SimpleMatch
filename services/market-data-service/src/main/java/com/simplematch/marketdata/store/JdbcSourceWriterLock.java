package com.simplematch.marketdata.store;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;

/** Existing partition-zero progress is the global transaction mutex for all Matching owners. */
final class JdbcSourceWriterLock {
  private JdbcSourceWriterLock() {}

  /** Writers must acquire their PostgreSQL snapshot after this row lock becomes available. */
  static void requireReadCommitted(Connection transaction) throws SQLException {
    if (transaction.getTransactionIsolation() != Connection.TRANSACTION_READ_COMMITTED) {
      throw new IllegalArgumentException("Market Data source writer requires READ COMMITTED");
    }
  }

  /** Locks an already pinned generation's progress; missing progress always fails closed. */
  static UUID lockPartitionZero(Connection transaction) {
    return JdbcClient.create(new SingleConnectionDataSource(transaction, true))
        .sql(
            """
            SELECT generation_id FROM market_data.market_data_partition_progress
            WHERE partition_id=0 FOR UPDATE
            """)
        .query((rs, rowNum) -> rs.getObject(1, UUID.class))
        .optional()
        .orElseThrow(
            () ->
                new IllegalStateException(
                    "Market Data source generation is not verified or partition zero progress "
                        + "is missing"));
  }
}
