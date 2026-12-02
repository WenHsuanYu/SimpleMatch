package com.simplematch.unifiedmarketdata.store;

import com.simplematch.unifiedmarketdata.store.JdbcUnifiedSourceLedger.Generation;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.UUID;

/** PostgreSQL-only boundary for an already verified initial Kafka generation. */
final class VerifiedSourcePinStore {
  private static final int PARTITIONS = 5;
  private static final int SHA256_BYTES = 32;

  private VerifiedSourcePinStore() {}

  static void pin(Connection transaction, VerifiedSourceBoundary proof) throws SQLException {
    final boolean newGeneration = insertGeneration(transaction, proof);
    if (newGeneration) {
      // The singleton INSERT fences competing first-time pins before progress exists.
      pinZeroCheckpoint(transaction, proof.generation().id(), 0, true);
    } else if (!UnifiedSourceWriterLock.lock(transaction)
        .equals(proof.generation().id())) {
      throw new IllegalStateException("Verified source partition zero uses another generation");
    }
    requireSameGeneration(transaction, proof);
    if (!newGeneration) {
      pinZeroCheckpoint(transaction, proof.generation().id(), 0, false);
    }
    for (int partition = 1; partition < PARTITIONS; partition++) {
      pinZeroCheckpoint(transaction, proof.generation().id(), partition, newGeneration);
    }
  }

  private static boolean insertGeneration(Connection transaction, VerifiedSourceBoundary proof)
      throws SQLException {
    final Generation requested = proof.generation();
    try (var sql = transaction.prepareStatement(
        """
        INSERT INTO unified_market_data.unified_generation (
          singleton, generation_id, trading_session_id, artifact_day,
          artifact_sha256, matching_image_digest, commands_topic_id, events_topic_id,
          open_barriers_sha256, routing_algorithm_version, created_at_unix_ms)
        VALUES (TRUE, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0)
        ON CONFLICT (singleton) DO NOTHING
        """)) {
      sql.setObject(1, requested.id());
      sql.setString(2, requested.tradingSessionId());
      sql.setObject(3, requested.artifactDay());
      sql.setString(4, requested.artifactSha256());
      sql.setString(5, proof.matchingImageDigest());
      sql.setString(6, proof.commandsTopicId().toString());
      sql.setString(7, proof.eventsTopicId().toString());
      sql.setBytes(8, proof.openBarriersSha256());
      sql.setString(9, requested.routingAlgorithmVersion());
      return sql.executeUpdate() == 1;
    }
  }

  private static void requireSameGeneration(Connection transaction, VerifiedSourceBoundary proof)
      throws SQLException {
    final Generation requested = proof.generation();
    try (var sql = transaction.prepareStatement(
        """
        SELECT generation_id, trading_session_id, artifact_day,
               artifact_sha256, matching_image_digest, commands_topic_id,
               events_topic_id, open_barriers_sha256, routing_algorithm_version
        FROM unified_market_data.unified_generation
        WHERE singleton=TRUE
        """);
        var rows = sql.executeQuery()) {
      if (!rows.next()) {
        throw new IllegalStateException("Verified Matching generation is missing");
      }
      requireGenerationFields(rows, requested);
      requireSourceFields(rows, proof);
    }
  }

  private static void requireGenerationFields(ResultSet rows, Generation requested)
      throws SQLException {
    if (!requested.id().equals(rows.getObject(1, UUID.class))
        || !requested.tradingSessionId().equals(rows.getString(2))
        || !requested.artifactDay().equals(rows.getObject(3, LocalDate.class))
        || !requested.artifactSha256().equals(rows.getString(4))
        || !requested.routingAlgorithmVersion().equals(rows.getString(9))) {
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

  private static void pinZeroCheckpoint(Connection transaction, UUID generation, int partition,
      boolean initialize)
      throws SQLException {
    if (initialize) {
      insertZeroCheckpoint(transaction, generation, partition);
    }
    requireZeroCheckpoint(transaction, generation, partition);
  }

  private static void insertZeroCheckpoint(
      Connection transaction, UUID generation, int partition) throws SQLException {
    try (var sql = transaction.prepareStatement(
        """
        INSERT INTO unified_market_data.unified_partition_progress (
          partition_id, expected_next_offset, prefix_sha256,
          source_provenance_sha256, generation_id, updated_at_unix_ms)
        VALUES (?, 0, ?, ?, ?, 0)
        """)) {
      sql.setInt(1, partition);
      sql.setBytes(2, new byte[SHA256_BYTES]);
      sql.setBytes(3, new byte[SHA256_BYTES]);
      sql.setObject(4, generation);
      if (sql.executeUpdate() != 1) {
        throw new IllegalStateException("Verified zero-offset checkpoint was not initialized");
      }
    }
  }

  private static void requireZeroCheckpoint(
      Connection transaction, UUID generation, int partition) throws SQLException {
    try (var sql = transaction.prepareStatement(
        """
        SELECT expected_next_offset, prefix_sha256, source_provenance_sha256, generation_id
        FROM unified_market_data.unified_partition_progress
        WHERE partition_id=? FOR UPDATE
        """)) {
      sql.setInt(1, partition);
      try (var rows = sql.executeQuery()) {
        if (!rows.next() || rows.getLong(1) != 0
            || !Arrays.equals(rows.getBytes(2), new byte[SHA256_BYTES])
            || !Arrays.equals(rows.getBytes(3), new byte[SHA256_BYTES])
            || !generation.equals(rows.getObject(4, UUID.class))) {
          throw new IllegalStateException("Verified zero-offset source checkpoint is fenced");
        }
      }
    }
  }
}
