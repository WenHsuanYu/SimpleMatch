package com.simplematch.marketdata.store;

import com.simplematch.marketdata.store.JdbcSourceLedger.Checkpoint;
import com.simplematch.marketdata.store.JdbcSourceLedger.Generation;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import org.apache.kafka.common.Uuid;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Consistent, fully audited PostgreSQL source watermark.
 *
 * <p>Never retain the JDBC connection: each acquisition closes its short REPEATABLE READ
 * transaction before the caller contacts Kafka.
 */
final class JdbcPinnedSourceSnapshot {
  private final VerifiedSourceBoundary boundary;
  private final List<Checkpoint> checkpoints;

  private JdbcPinnedSourceSnapshot(VerifiedSourceBoundary boundary, List<Checkpoint> checkpoints) {
    this.boundary = boundary;
    this.checkpoints = List.copyOf(checkpoints);
  }

  static JdbcPinnedSourceSnapshot read(
      DataSourceTransactionManager manager, Duration timeout) {
    return read(manager, timeout, JdbcTransactionDeadline.DEFAULT_LOCK_TIMEOUT);
  }

  static JdbcPinnedSourceSnapshot read(
      DataSourceTransactionManager manager, Duration timeout, Duration lockTimeout) {
    final var deadline = JdbcTransactionDeadline.forAudit(timeout, lockTimeout);
    final var jdbc = new JdbcTemplate(manager.getDataSource());
    final var transaction = new TransactionTemplate(manager);
    transaction.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
    transaction.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    return transaction.execute(status ->
        jdbc.execute((ConnectionCallback<JdbcPinnedSourceSnapshot>) connection -> {
          deadline.apply(connection);
          return readInTransaction(connection);
        }));
  }

  private static JdbcPinnedSourceSnapshot readInTransaction(Connection transaction)
      throws SQLException {
    final var boundary = readBoundary(transaction);
    final var ledger = new JdbcSourceLedger();
    final int partitionCount = boundary.generation().partitionCount();
    requireSelectedSourceRange(transaction, partitionCount);
    final List<Checkpoint> checkpoints = new ArrayList<>(partitionCount);
    for (int partition = 0; partition < partitionCount; partition++) {
      final var checkpoint = ledger.verifyCheckpoint(transaction, partition);
      if (!boundary.generation().id().equals(checkpoint.generationId())) {
        throw new IllegalStateException("PostgreSQL partition uses another source generation");
      }
      checkpoints.add(checkpoint);
    }
    return new JdbcPinnedSourceSnapshot(boundary, checkpoints);
  }

  private static void requireSelectedSourceRange(Connection transaction, int partitionCount) {
    final boolean exceeds =
        JdbcClient.create(new SingleConnectionDataSource(transaction, true))
            .sql(
                """
                SELECT EXISTS (SELECT 1 FROM market_data.market_data_partition_progress
                               WHERE partition_id >= ?),
                       EXISTS (SELECT 1 FROM market_data.market_data_source_inbox
                               WHERE partition_id >= ?)
                """)
            .params(partitionCount, partitionCount)
            .query((rows, rowNum) -> rows.getBoolean(1) || rows.getBoolean(2))
            .optional()
            .orElse(true);
    if (exceeds) {
      throw new IllegalStateException("Durable source exceeds pinned Matching topology");
    }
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
    for (int partition = 0; partition < boundary.generation().partitionCount(); partition++) {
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

  private static VerifiedSourceBoundary readBoundary(Connection transaction) {
    return JdbcClient.create(new SingleConnectionDataSource(transaction, true))
        .sql(
            """
            SELECT generation_id, trading_session_id, artifact_day, artifact_sha256,
                   matching_image_digest, commands_topic_id, events_topic_id,
                   open_barriers_sha256, routing_algorithm_version, partition_count
            FROM market_data.market_data_generation WHERE singleton=TRUE
            """)
        .query((rows, rowNum) -> {
          final Generation generation = new Generation(
              rows.getObject(1, UUID.class), rows.getString(2),
              rows.getObject(3, LocalDate.class), rows.getString(4),
              rows.getString(9), rows.getInt(10));
          return new VerifiedSourceBoundary(
              generation,
              rows.getString(5),
              new VerifiedSourceBoundary.TopicInstances(
                  Uuid.fromString(rows.getString(6)), Uuid.fromString(rows.getString(7))),
              new VerifiedSourceBoundary.OpenBarrierProof(
                  new long[generation.partitionCount()], rows.getBytes(8)));
        })
        .optional()
        .orElseThrow(
            () ->
                new IllegalStateException(
                    "Nonempty Kafka history cannot create or infer a missing PostgreSQL "
                        + "generation"));
  }
}
