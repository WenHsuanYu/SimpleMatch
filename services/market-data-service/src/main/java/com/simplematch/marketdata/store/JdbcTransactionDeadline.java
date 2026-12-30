package com.simplematch.marketdata.store;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;

/** PostgreSQL server-side transaction-local bounds for source audit, pin, and delivery writes. */
record JdbcTransactionDeadline(
    Duration lockTimeout, Duration statementTimeout, Duration transactionTimeout) {
  static final Duration DEFAULT_LOCK_TIMEOUT = Duration.ofSeconds(2);
  static final Duration DEFAULT_QUERY_TIMEOUT = Duration.ofSeconds(2);
  static final JdbcTransactionDeadline DEFAULT =
      new JdbcTransactionDeadline(
          DEFAULT_LOCK_TIMEOUT, Duration.ofSeconds(5), Duration.ofSeconds(10));

  JdbcTransactionDeadline {
    requirePgBounds(lockTimeout, "lock timeout");
    requirePgBounds(statementTimeout, "statement timeout");
    requirePgBounds(transactionTimeout, "transaction timeout");
  }

  /** Builds a deadline applying the same upper bound to statement and transaction timeouts. */
  static JdbcTransactionDeadline forAudit(Duration timeout, Duration lockTimeout) {
    return new JdbcTransactionDeadline(lockTimeout, timeout, timeout);
  }

  /** Converts a positive duration to whole JDBC query-timeout seconds (at least 1s). */
  static int toQueryTimeoutSeconds(Duration timeout) {
    requirePgBounds(timeout, "query timeout");
    return (int) Math.max(1L, Math.min(Integer.MAX_VALUE, timeout.toSeconds()));
  }

  /** Applies transaction-local limits before any source query or mutation. */
  void apply(Connection transaction) throws SQLException {
    if (transaction.getAutoCommit()) {
      throw new IllegalArgumentException("Market Data deadline requires a transaction");
    }
    JdbcClient.create(new SingleConnectionDataSource(transaction, true))
        .sql(
            """
            SELECT set_config('lock_timeout', ?, true),
                   set_config('statement_timeout', ?, true),
                   set_config('transaction_timeout', ?, true)
            """)
        .params(
            lockTimeout.toMillis() + "ms",
            statementTimeout.toMillis() + "ms",
            transactionTimeout.toMillis() + "ms")
        .query(rs -> {});
  }

  private static void requirePgBounds(Duration timeout, String name) {
    if (timeout == null
        || timeout.compareTo(Duration.ofMillis(1)) < 0
        || timeout.compareTo(Duration.ofMillis(Integer.MAX_VALUE)) > 0) {
      throw new IllegalArgumentException(
          "Market Data " + name + " is outside PostgreSQL range");
    }
  }
}
