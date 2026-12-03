package com.simplematch.unifiedmarketdata.store;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Objects;

/** PostgreSQL server-side bound for a whole offline or source-audit transaction. */
record UnifiedTransactionDeadline(Duration timeout) {
  UnifiedTransactionDeadline {
    Objects.requireNonNull(timeout, "transaction timeout");
    if (timeout.compareTo(Duration.ofMillis(1)) < 0
        || timeout.compareTo(Duration.ofMillis(Integer.MAX_VALUE)) > 0) {
      throw new IllegalArgumentException("Unified transaction timeout is outside PostgreSQL range");
    }
  }

  /** Applies transaction-local limits before any source query or mutation. */
  void apply(Connection transaction) throws SQLException {
    if (transaction.getAutoCommit()) {
      throw new IllegalArgumentException("Unified deadline requires a transaction");
    }
    final String milliseconds = timeout.toMillis() + "ms";
    try (var sql = transaction.prepareStatement(
        """
        SELECT set_config('lock_timeout', '2s', true),
               set_config('statement_timeout', ?, true),
               set_config('transaction_timeout', ?, true)
        """)) {
      sql.setString(1, milliseconds);
      sql.setString(2, milliseconds);
      sql.execute();
    }
  }
}
