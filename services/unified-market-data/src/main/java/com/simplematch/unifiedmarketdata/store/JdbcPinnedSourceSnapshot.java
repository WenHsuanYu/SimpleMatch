package com.simplematch.unifiedmarketdata.store;

import com.simplematch.unifiedmarketdata.store.JdbcUnifiedSourceLedger.Checkpoint;
import com.simplematch.unifiedmarketdata.store.JdbcUnifiedSourceLedger.Generation;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import javax.sql.DataSource;
import org.apache.kafka.common.Uuid;

/**
 * Consistent, fully audited PostgreSQL source watermark.
 *
 * <p>Never retain the JDBC connection: each acquisition closes its short REPEATABLE READ
 * transaction before the caller contacts Kafka. Bound lock acquisition separately from the
 * retained-history scan, whose duration depends on the number of source records.
 */
final class JdbcPinnedSourceSnapshot {
  private static final int PARTITIONS = 5;
  private final VerifiedSourceBoundary boundary;
  private final List<Checkpoint> checkpoints;

  private JdbcPinnedSourceSnapshot(VerifiedSourceBoundary boundary, List<Checkpoint> checkpoints) {
    this.boundary = boundary;
    this.checkpoints = List.copyOf(checkpoints);
  }

  static JdbcPinnedSourceSnapshot read(DataSource database, Duration timeout) throws SQLException {
    final var deadline = new UnifiedTransactionDeadline(timeout);
    try (var transaction = database.getConnection()) {
      transaction.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
      transaction.setAutoCommit(false);
      try {
        deadline.apply(transaction);
        final var snapshot = readInTransaction(transaction);
        transaction.commit();
        return snapshot;
      } catch (SQLException | RuntimeException failed) {
        try {
          transaction.rollback();
        } catch (SQLException rollback) {
          failed.addSuppressed(rollback);
        }
        throw failed;
      }
    }
  }

  /** Audits one caller-owned snapshot, serializing with writers at READ COMMITTED. */
  static JdbcPinnedSourceSnapshot readInTransaction(Connection transaction) throws SQLException {
    if (transaction.getAutoCommit()) {
      throw new IllegalArgumentException("Unified source audit requires a transaction");
    }
    if (transaction.getTransactionIsolation() == Connection.TRANSACTION_READ_COMMITTED) {
      UnifiedSourceWriterLock.lock(transaction);
    }
    final var boundary = readBoundary(transaction);
    final var ledger = new JdbcUnifiedSourceLedger();
    final List<Checkpoint> checkpoints = new ArrayList<>(PARTITIONS);
    for (int partition = 0; partition < PARTITIONS; partition++) {
      final var checkpoint = ledger.checkpoint(transaction, partition);
      if (!boundary.generation().id().equals(checkpoint.generationId())) {
        throw new IllegalStateException("PostgreSQL partition uses another source generation");
      }
      checkpoints.add(checkpoint);
    }
    return new JdbcPinnedSourceSnapshot(boundary, checkpoints);
  }

  VerifiedSourceBoundary boundary() {
    return boundary;
  }

  Checkpoint checkpoint(int partition) {
    return checkpoints.get(partition);
  }

  void requireUnchanged(JdbcPinnedSourceSnapshot other) {
    requireSourceUnchanged(other);
    requireCheckpointsUnchanged(other);
  }

  private void requireSourceUnchanged(JdbcPinnedSourceSnapshot other) {
    final var source = boundary;
    final var newSource = other.boundary;
    if (!source.generation().equals(newSource.generation())
        || !source.matchingImageDigest().equals(newSource.matchingImageDigest())
        || !source.commandsTopicId().equals(newSource.commandsTopicId())
        || !source.eventsTopicId().equals(newSource.eventsTopicId())
        || !Arrays.equals(source.openBarriersSha256(), newSource.openBarriersSha256())) {
      throw new IllegalStateException(
          "Durable Kafka source generation changed during verification");
    }
  }

  private void requireCheckpointsUnchanged(JdbcPinnedSourceSnapshot other) {
    for (int partition = 0; partition < PARTITIONS; partition++) {
      final Checkpoint before = checkpoint(partition);
      final Checkpoint after = other.checkpoint(partition);
      if (!before.generationId().equals(after.generationId())
          || before.expectedNextOffset() != after.expectedNextOffset()
          || !Arrays.equals(before.prefixSha256(), after.prefixSha256())
          || !Arrays.equals(before.sourceProvenanceSha256(), after.sourceProvenanceSha256())) {
        throw new IllegalStateException("PostgreSQL source checkpoint moved during verification");
      }
    }
  }

  private static VerifiedSourceBoundary readBoundary(Connection transaction) throws SQLException {
    try (var sql = transaction.prepareStatement(
        """
        SELECT generation_id, trading_session_id, artifact_day, artifact_sha256,
               matching_image_digest, commands_topic_id, events_topic_id,
               open_barriers_sha256, routing_algorithm_version
        FROM unified_market_data.unified_generation WHERE singleton=TRUE
        """);
        var rows = sql.executeQuery()) {
      if (!rows.next()) {
        throw new IllegalStateException(
            "Nonempty Kafka history cannot create or infer a missing PostgreSQL generation");
      }
      final Generation generation = new Generation(
          rows.getObject(1, UUID.class), rows.getString(2),
          rows.getObject(3, LocalDate.class), rows.getString(4), rows.getString(9));
      return new VerifiedSourceBoundary(generation, rows.getString(5),
          new long[PARTITIONS], Uuid.fromString(rows.getString(6)),
          Uuid.fromString(rows.getString(7)), rows.getBytes(8));
    }
  }
}
