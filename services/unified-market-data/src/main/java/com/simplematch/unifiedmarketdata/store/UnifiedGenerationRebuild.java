package com.simplematch.unifiedmarketdata.store;

import com.simplematch.unifiedmarketdata.store.JdbcUnifiedSourceLedger.Generation;
import java.io.IOException;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Arrays;
import java.util.Objects;
import java.util.UUID;
import org.postgresql.ds.PGSimpleDataSource;

/** Atomic reconstruction of the five Unified tables from a complete retained source. */
final class UnifiedGenerationRebuild {
  private UnifiedGenerationRebuild() {}

  /** Auditable observed work, not a calibrated maintenance latency guarantee. */
  record Evidence(Generation generation, long records, long bytes,
                  Duration proofElapsed, Duration replayElapsed) {}

  /** Exact disposable PostgreSQL instance and original retained-source identity. */
  record Target(UUID runId, String database, String systemIdentifier, Generation generation,
                String matchingImage) {
    Target {
      Objects.requireNonNull(runId, "Local run ID");
      if (!("simplematch_run_" + runId.toString().replace("-", "")).equals(database)
          || systemIdentifier == null || !systemIdentifier.matches("[0-9]{10,20}")) {
        throw new IllegalStateException("Unified rebuild requires a disposable Local database");
      }
      Objects.requireNonNull(generation, "original generation");
      Objects.requireNonNull(matchingImage, "Matching image");
    }

    void requireDatabase(Connection connection) throws SQLException {
      try (var sql = connection.prepareStatement(
          """
              SELECT current_database(), current_setting('cluster_name'),
                     system_identifier::text, session_user, current_user,
                     (SELECT rolsuper FROM pg_catalog.pg_roles WHERE rolname=current_user),
                     has_schema_privilege(current_user, 'unified_market_data', 'CREATE'),
                     has_database_privilege(current_user, current_database(), 'CREATE')
              FROM pg_catalog.pg_control_system()
          """)) {
        sql.setQueryTimeout(2);
        try (var rows = sql.executeQuery()) {
          if (!rows.next() || !matchesInstance(rows) || !authorizedMigrator(rows)) {
            throw new IllegalStateException(
                "Unified rebuild requires its exact restricted run-owned Local database");
          }
        }
      }
    }

    private boolean matchesInstance(ResultSet rows) throws SQLException {
      return database.equals(rows.getString(1)) && database.equals(rows.getString(2))
          && systemIdentifier.equals(rows.getString(3));
    }

    private static boolean authorizedMigrator(ResultSet rows) throws SQLException {
      return "unified_market_data_migrator".equals(rows.getString(4))
          && "unified_market_data_migrator".equals(rows.getString(5))
          && !rows.getBoolean(6) && rows.getBoolean(7) && !rows.getBoolean(8);
    }

    void requireSource(VerifiedSourceBoundary observed) {
      if (!generation.equals(observed.generation())
          || !matchingImage.equals(observed.matchingImageDigest())) {
        throw new IllegalStateException("Unified rebuild source differs from selected generation");
      }
    }
  }

  /** Audits independently supplied Local ownership before prompting or mutating. */
  static void inspect(PGSimpleDataSource migrator, Target target, Duration proofTimeout)
      throws SQLException {
    Objects.requireNonNull(target, "run-owned target");
    try (var connection = migrator.getConnection()) {
      target.requireDatabase(connection);
    }
    target.requireSource(JdbcPinnedSourceSnapshot.read(migrator, proofTimeout).boundary());
  }

  /**
   * Offline maintenance only. The caller must establish actual old-process termination and
   * prevent external starts until completion. A released session lock alone is not that proof.
   * This method holds the cooperating-runtime admission lock from capture through commit,
   * authenticates the migrator, and never joins a Kafka group or acknowledges an offset.
   * The explicit transaction timeout covers replacement, semantic replay and final audit;
   * the proof timeout separately bounds each source verification operation.
   * A failed or uncertain commit must be inspected against durable state before any retry.
   */
  static Evidence rebuildConfirmed(PGSimpleDataSource migrator, String bootstrap,
      Duration proofTimeout, Path replayDirectory, long maximumBytes,
      Duration transactionTimeout, Target target) throws SQLException, IOException {
    Objects.requireNonNull(target, "confirmed target");
    final var deadline = new UnifiedTransactionDeadline(transactionTimeout);
    try (var ownership = UnifiedRuntimeOwnership.acquire(migrator)) {
      final var transaction = ownership.maintenanceSession();
      target.requireDatabase(transaction);
      try {
        final Evidence evidence;
        final long proofStarted = System.nanoTime();
        try (var replay = new KafkaRetainedHistoryVerifier().capture(
            bootstrap, migrator, proofTimeout, replayDirectory, maximumBytes)) {
          target.requireSource(replay.original().boundary());
          final var proofElapsed = Duration.ofNanos(System.nanoTime() - proofStarted);
          transaction.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
          transaction.setAutoCommit(false);
          deadline.apply(transaction);
          final long replayStarted = System.nanoTime();
          final var replacement = reconstruct(transaction, replay);
          evidence = new Evidence(replacement, replay.recordCount(), replay.encodedBytes(),
              proofElapsed, Duration.ofNanos(System.nanoTime() - replayStarted));
        }
        // Capture integrity and cleanup must both succeed before the durable switch.
        transaction.commit();
        return evidence;
      } catch (SQLException | IOException | RuntimeException | Error failure) {
        try {
          if (!transaction.getAutoCommit()) {
            transaction.rollback();
          }
        } catch (SQLException rollback) {
          failure.addSuppressed(rollback);
        }
        throw failure;
      }
    }
  }

  private static Generation reconstruct(Connection transaction, VerifiedRetainedReplay replay)
      throws SQLException, IOException {
    final var original = replay.original();
    original.requireUnchanged(JdbcPinnedSourceSnapshot.readInTransaction(transaction));
    final var source = original.boundary();
    final var previous = source.generation();
    final var replacement = new Generation(UUID.randomUUID(), previous.tradingSessionId(),
        previous.artifactDay(), previous.artifactSha256(), previous.routingAlgorithmVersion());
    clearProjection(transaction);
    final var ledger = new JdbcUnifiedSourceLedger();
    ledger.pinVerifiedGeneration(transaction, new VerifiedSourceBoundary(replacement,
        source.matchingImageDigest(), source.openBarrierOffsets(), source.commandsTopicId(),
        source.eventsTopicId(), source.openBarriersSha256()));
    final var book = new UnifiedBookApplication();
    final long[] nextVisibleFrom = new long[5];
    replay.replay(record -> {
      final int partition = record.partition();
      book.apply(transaction, book.validate(record, replacement), nextVisibleFrom[partition]);
      nextVisibleFrom[partition] = Math.addExact(record.offset(), 1L);
    });
    requireReconstructedHistory(transaction, replay, replacement, ledger);
    return replacement;
  }

  private static void clearProjection(Connection transaction) throws SQLException {
    try (var sql = transaction.createStatement()) {
      sql.executeUpdate("DELETE FROM unified_market_data.unified_instrument_latest");
      sql.executeUpdate("DELETE FROM unified_market_data.unified_order_book_entries");
      sql.executeUpdate("DELETE FROM unified_market_data.unified_source_inbox");
      sql.executeUpdate("DELETE FROM unified_market_data.unified_partition_progress");
      if (sql.executeUpdate("DELETE FROM unified_market_data.unified_generation") != 1) {
        throw new IllegalStateException("Unified rebuild requires exactly one prior generation");
      }
    }
  }

  private static void requireReconstructedHistory(Connection transaction,
      VerifiedRetainedReplay replay, Generation replacement, JdbcUnifiedSourceLedger ledger)
      throws SQLException {
    for (int partition = 0; partition < 5; partition++) {
      final var expected = replay.checkpoint(partition);
      final var actual = ledger.checkpoint(transaction, partition);
      if (!replacement.id().equals(actual.generationId())
          || expected.expectedNextOffset() != actual.expectedNextOffset()
          || !Arrays.equals(expected.prefixSha256(), actual.prefixSha256())
          || !Arrays.equals(expected.sourceProvenanceSha256(), actual.sourceProvenanceSha256())) {
        throw new IllegalStateException("Unified rebuilt checkpoint differs from retained history");
      }
    }
  }
}
