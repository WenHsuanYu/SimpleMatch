package com.simplematch.marketdata.store;

import com.google.protobuf.InvalidProtocolBufferException;
import com.simplematch.marketdata.store.JdbcSourceLedger.Generation;
import java.util.Objects;
import java.util.function.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Owns the source transaction: PostgreSQL commit must complete before Kafka acknowledgment.
 *
 * <p>The callback only acknowledges the already committed source; it does not participate in
 * the database transaction. A failed callback leaves durable PostgreSQL progress for replay.
 */
public final class SourceDeliveryCoordinator {
  private final JdbcTemplate jdbc;
  private final TransactionTemplate transaction;
  private final Generation generation;
  private final BookProjectionService book;
  private final JdbcTransactionDeadline transactionDeadline;

  /** Requires the pinned source generation and independently provisioned runtime database. */
  public SourceDeliveryCoordinator(DataSourceTransactionManager manager, Generation generation,
      BookProjectionService book) {
    this(manager, generation, book, JdbcTransactionDeadline.DEFAULT);
  }

  SourceDeliveryCoordinator(DataSourceTransactionManager manager, Generation generation,
      BookProjectionService book, JdbcTransactionDeadline transactionDeadline) {
    jdbc = new JdbcTemplate(Objects.requireNonNull(manager.getDataSource(), "database"));
    transaction = new TransactionTemplate(manager);
    transaction.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
    transaction.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    this.generation = Objects.requireNonNull(generation, "generation");
    this.book = Objects.requireNonNull(book, "book");
    this.transactionDeadline = transactionDeadline;
  }

  /**
   * Commits one validated physical Kafka record before invoking acknowledgment exactly once.
   * Caller must not swallow errors: the consumer must redeliver if acknowledgment fails.
   */
  public BookProjectionService.ApplyResult deliver(
      ConsumerRecord<byte[], byte[]> record, Runnable acknowledge)
      throws InvalidProtocolBufferException {
    return deliver(record, snapshot -> {}, acknowledge);
  }

  /**
   * Attempts a bounded, nonblocking publication after PostgreSQL commit and before Kafka ACK.
   * A failed publication does not prevent the ACK, but is reported afterward so the source
   * owner can fail all streams and stop instead of serving silently stale data.
   */
  public BookProjectionService.ApplyResult deliver(ConsumerRecord<byte[], byte[]> record,
      Consumer<BookSnapshot> publish, Runnable acknowledge)
      throws InvalidProtocolBufferException {
    return deliver(record, record.offset(), publish, acknowledge);
  }

  BookProjectionService.ApplyResult deliver(ConsumerRecord<byte[], byte[]> record,
      long priorNextOffset, Consumer<BookSnapshot> publish, Runnable acknowledge)
      throws InvalidProtocolBufferException {
    final var validated = book.validate(record, generation);
    final BookProjectionService.ApplyResult result;
    try {
      result = Objects.requireNonNull(transaction.execute(status ->
          jdbc.execute((ConnectionCallback<BookProjectionService.ApplyResult>) connection -> {
            transactionDeadline.apply(connection);
            return book.apply(connection, validated, priorNextOffset);
          })));
    } catch (RuntimeException failure) {
      book.invalidateMemoryState();
      throw failure;
    }
    publishThenAcknowledge(result, publish, acknowledge);
    return result;
  }

  private static void publishThenAcknowledge(BookProjectionService.ApplyResult committed,
      Consumer<BookSnapshot> publish, Runnable acknowledge) {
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
}
