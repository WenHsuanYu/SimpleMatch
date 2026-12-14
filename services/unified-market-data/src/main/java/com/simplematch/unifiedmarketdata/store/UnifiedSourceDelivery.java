package com.simplematch.unifiedmarketdata.store;

import com.google.protobuf.InvalidProtocolBufferException;
import com.simplematch.contracts.marketdata.runtime.v1.MarketDataSnapshot;
import com.simplematch.unifiedmarketdata.store.JdbcUnifiedSourceLedger.Generation;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;
import java.util.function.Consumer;
import javax.sql.DataSource;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/**
 * Owns the source transaction: PostgreSQL commit must complete before Kafka acknowledgment.
 *
 * <p>The callback only acknowledges the already committed source; it does not participate in
 * the database transaction. A failed callback leaves durable PostgreSQL progress for replay.
 */
public final class UnifiedSourceDelivery {
  private final DataSource database;
  private final Generation generation;
  private final UnifiedBookApplication book;

  /** Requires the pinned source generation and independently provisioned runtime database. */
  public UnifiedSourceDelivery(DataSource database, Generation generation,
      UnifiedBookApplication book) {
    this.database = Objects.requireNonNull(database, "database");
    this.generation = Objects.requireNonNull(generation, "generation");
    this.book = Objects.requireNonNull(book, "book");
  }

  /**
   * Commits one validated physical Kafka record before invoking acknowledgment exactly once.
   * Caller must not swallow errors: the consumer must redeliver if acknowledgment fails.
   */
  public UnifiedBookApplication.ApplyResult deliver(
      ConsumerRecord<byte[], byte[]> record, Runnable acknowledge)
      throws SQLException, InvalidProtocolBufferException {
    return deliver(record, snapshot -> {}, acknowledge);
  }

  /**
   * Attempts a bounded, nonblocking publication after PostgreSQL commit and before Kafka ACK.
   * A failed publication does not prevent the ACK, but is reported afterward so the source
   * owner can fail all streams and stop instead of serving silently stale data.
   */
  public UnifiedBookApplication.ApplyResult deliver(ConsumerRecord<byte[], byte[]> record,
      Consumer<MarketDataSnapshot> publish, Runnable acknowledge)
      throws SQLException, InvalidProtocolBufferException {
    return deliver(record, record.offset(), publish, acknowledge);
  }

  UnifiedBookApplication.ApplyResult deliver(ConsumerRecord<byte[], byte[]> record,
      long priorNextOffset, Consumer<MarketDataSnapshot> publish, Runnable acknowledge)
      throws SQLException, InvalidProtocolBufferException {
    Objects.requireNonNull(acknowledge, "acknowledgment");
    Objects.requireNonNull(publish, "nonblocking committed snapshot publisher");
    final var validated = book.validate(record, generation);
    final UnifiedBookApplication.ApplyResult result;
    try (var transaction = database.getConnection()) {
      transaction.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
      transaction.setAutoCommit(false);
      try {
        boundTransaction(transaction);
        result = book.apply(transaction, validated, priorNextOffset);
        transaction.commit();
      } catch (SQLException | RuntimeException failed) {
        try {
          transaction.rollback();
        } catch (SQLException rollbackFailed) {
          failed.addSuppressed(rollbackFailed);
        }
        throw failed;
      }
    }
    publishThenAcknowledge(result, publish, acknowledge);
    return result;
  }

  private static void publishThenAcknowledge(UnifiedBookApplication.ApplyResult committed,
      Consumer<MarketDataSnapshot> publish, Runnable acknowledge) {
    RuntimeException publicationFailure = null;
    try {
      committed.visibleSnapshot().ifPresent(publish);
    } catch (RuntimeException failed) {
      publicationFailure = failed;
    }
    try {
      acknowledge.run();
    } catch (RuntimeException ackFailure) {
      if (publicationFailure != null) {
        ackFailure.addSuppressed(publicationFailure);
      }
      throw ackFailure;
    }
    if (publicationFailure != null) {
      throw new IllegalStateException("Committed snapshot publication failure after Kafka ACK",
          publicationFailure);
    }
  }

  /**
   * PostgreSQL 18 server-side limits; a stalled global writer lock must not block Kafka forever.
   * Each limit is transaction-local and never changes the pooled session's defaults.
   */
  private static void boundTransaction(Connection transaction) throws SQLException {
    try (var sql = transaction.createStatement()) {
      sql.execute("SET LOCAL lock_timeout = '2s'");
      sql.execute("SET LOCAL statement_timeout = '5s'");
      sql.execute("SET LOCAL transaction_timeout = '10s'");
    }
  }
}
