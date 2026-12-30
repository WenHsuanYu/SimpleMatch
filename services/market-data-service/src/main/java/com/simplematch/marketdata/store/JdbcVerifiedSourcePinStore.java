package com.simplematch.marketdata.store;

import com.simplematch.marketdata.store.JdbcSourceLedger.Generation;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;

/** PostgreSQL-only boundary for an already verified initial Kafka generation. */
final class JdbcVerifiedSourcePinStore {
  private static final int SHA256_BYTES = 32;

  private JdbcVerifiedSourcePinStore() {}

  static void pin(Connection transaction, VerifiedSourceBoundary proof) {
    final var ds = new SingleConnectionDataSource(transaction, true);
    final JdbcClient db = JdbcClient.create(ds);
    requireDistinctFromCompletedDays(db, proof);
    final UUID generationId = proof.generation().id();
    final int partitionCount = proof.generation().partitionCount();
    final boolean newGeneration = insertGeneration(db, proof);
    if (newGeneration) {
      insertZeroCheckpointsBatch(ds, generationId, partitionCount);
    } else if (!JdbcSourceWriterLock.lockPartitionZero(transaction).equals(generationId)) {
      throw new IllegalStateException("Verified source partition zero uses another generation");
    }
    requireSameGeneration(db, proof);
    requireAllZeroCheckpoints(db, generationId, partitionCount);
  }

  private static void requireDistinctFromCompletedDays(
      JdbcClient db, VerifiedSourceBoundary proof) {
    final Generation requested = proof.generation();
    final String commandsTopicId = proof.commandsTopicId().toString();
    final String eventsTopicId = proof.eventsTopicId().toString();
    db.sql(
            """
            SELECT MAX(trading_day),
                   EXISTS (
                     SELECT 1 FROM market_data.market_data_completed_days
                     WHERE generation_id = ?
                        OR trading_session_id = ?
                        OR commands_topic_id IN (?, ?)
                        OR events_topic_id IN (?, ?)
                   )
            FROM market_data.market_data_completed_days
            """)
        .params(
            requested.id(),
            requested.tradingSessionId(),
            commandsTopicId,
            eventsTopicId,
            commandsTopicId,
            eventsTopicId)
        .query(rows -> {
          final LocalDate latestCompleted = rows.getObject(1, LocalDate.class);
          if (latestCompleted != null && !requested.artifactDay().isAfter(latestCompleted)) {
            throw new IllegalStateException(
                "Market Data cannot pin an artifact day on or before completed trading day "
                    + latestCompleted);
          }
          if (rows.getBoolean(2)) {
            throw new IllegalStateException(
                "Market Data cannot reuse a completed day's generation, session, or topic "
                    + "identity");
          }
        });
  }

  private static boolean insertGeneration(JdbcClient db, VerifiedSourceBoundary proof) {
    final Generation requested = proof.generation();
    return db.sql(
            """
            INSERT INTO market_data.market_data_generation (
              singleton, generation_id, trading_session_id, artifact_day,
              artifact_sha256, matching_image_digest, commands_topic_id, events_topic_id,
              open_barriers_sha256, routing_algorithm_version, partition_count, created_at_unix_ms)
            VALUES (TRUE, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0)
            ON CONFLICT (singleton) DO NOTHING
            """)
        .params(
            requested.id(),
            requested.tradingSessionId(),
            requested.artifactDay(),
            requested.artifactSha256(),
            proof.matchingImageDigest(),
            proof.commandsTopicId().toString(),
            proof.eventsTopicId().toString(),
            proof.openBarriersSha256(),
            requested.routingAlgorithmVersion(),
            requested.partitionCount())
        .update() == 1;
  }

  private static void requireSameGeneration(JdbcClient db, VerifiedSourceBoundary proof) {
    final Generation requested = proof.generation();
    final boolean found =
        db.sql(
                """
                SELECT generation_id, trading_session_id, artifact_day,
                       artifact_sha256, matching_image_digest, commands_topic_id,
                       events_topic_id, open_barriers_sha256, routing_algorithm_version,
                       partition_count
                FROM market_data.market_data_generation
                WHERE singleton=TRUE
                """)
            .query((rows, rowNum) -> {
              requireGenerationFields(rows, requested);
              requireSourceFields(rows, proof);
              return true;
            })
            .optional()
            .orElse(false);
    if (!found) {
      throw new IllegalStateException("Verified Matching generation is missing");
    }
  }

  private static void requireGenerationFields(ResultSet rows, Generation requested)
      throws SQLException {
    if (!requested.id().equals(rows.getObject(1, UUID.class))
        || !requested.tradingSessionId().equals(rows.getString(2))
        || !requested.artifactDay().equals(rows.getObject(3, LocalDate.class))
        || !requested.artifactSha256().equals(rows.getString(4))
        || !requested.routingAlgorithmVersion().equals(rows.getString(9))
        || requested.partitionCount() != rows.getInt(10)) {
      throw new IllegalStateException("Verified Matching generation identity is fenced");
    }
  }

  private static void requireSourceFields(ResultSet rows, VerifiedSourceBoundary proof)
      throws SQLException {
    if (!proof.matchingImageDigest().equals(rows.getString(5))
        || !proof.commandsTopicId().toString().equals(rows.getString(6))
        || !proof.eventsTopicId().toString().equals(rows.getString(7))
        || !Arrays.equals(proof.openBarriersSha256(), rows.getBytes(8))) {
      throw new IllegalStateException("Verified Kafka source instance is fenced");
    }
  }

  private static void insertZeroCheckpointsBatch(
      SingleConnectionDataSource ds, UUID generation, int partitionCount) {
    final byte[] zeroDigest = new byte[SHA256_BYTES];
    final List<Object[]> args = new ArrayList<>(partitionCount);
    for (int partition = 0; partition < partitionCount; partition++) {
      args.add(new Object[] {partition, zeroDigest, zeroDigest, generation});
    }
    final int[] counts =
        new JdbcTemplate(ds)
            .batchUpdate(
                """
                INSERT INTO market_data.market_data_partition_progress (
                  partition_id, expected_next_offset, prefix_sha256,
                  source_provenance_sha256, generation_id, updated_at_unix_ms)
                VALUES (?, 0, ?, ?, ?, 0)
                """,
                args);
    if (counts.length != partitionCount) {
      throw new IllegalStateException("Verified zero-offset checkpoints were not initialized");
    }
    for (int count : counts) {
      if (count != 1) {
        throw new IllegalStateException("Verified zero-offset checkpoint was not initialized");
      }
    }
  }

  private static void requireAllZeroCheckpoints(
      JdbcClient db, UUID generation, int partitionCount) {
    final byte[] zeroDigest = new byte[SHA256_BYTES];
    final AtomicInteger expectedPartition = new AtomicInteger();
    db.sql(
            """
            SELECT partition_id, expected_next_offset, prefix_sha256,
                   source_provenance_sha256, generation_id
            FROM market_data.market_data_partition_progress
            WHERE partition_id BETWEEN 0 AND ?
            ORDER BY partition_id
            FOR UPDATE
            """)
        .param(partitionCount - 1)
        .query(rows -> {
          if (rows.getInt(1) != expectedPartition.getAndIncrement()
              || rows.getLong(2) != 0
              || !Arrays.equals(rows.getBytes(3), zeroDigest)
              || !Arrays.equals(rows.getBytes(4), zeroDigest)
              || !generation.equals(rows.getObject(5, UUID.class))) {
            throw new IllegalStateException("Verified zero-offset source checkpoint is fenced");
          }
        });
    if (expectedPartition.get() != partitionCount) {
      throw new IllegalStateException("Verified zero-offset source checkpoint is fenced");
    }
  }
}
