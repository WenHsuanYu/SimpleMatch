package com.simplematch.unifiedmarketdata.store;

import com.simplematch.unifiedmarketdata.store.JdbcUnifiedSourceLedger.Generation;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Objects;
import javax.sql.DataSource;

/**
 * Proves the retained Kafka source before adopting a fresh or existing PostgreSQL generation.
 *
 * <p>A new generation may be pinned only after all five retained Open Barriers are verified
 * and every matching.events partition is empty. Restart never creates a new generation,
 * clears progress, or infers a missing Kafka boundary from existing business events.
 */
final class UnifiedSourceStartup {
  private UnifiedSourceStartup() {}

  /** Cold-starts or cold-verifies one source history without touching Kafka committed offsets. */
  static void verifyOrPin(String bootstrap, DataSource database, Generation generation,
      String matchingImage, Duration timeout) throws SQLException {
    Objects.requireNonNull(database, "PostgreSQL source owner");
    Objects.requireNonNull(generation, "requested generation");
    Objects.requireNonNull(matchingImage, "Matching image digest");
    if (hasPinnedGeneration(database)) {
      final var pinned = JdbcPinnedSourceSnapshot.read(database, timeout).boundary();
      if (!generation.equals(pinned.generation())
          || !matchingImage.equals(pinned.matchingImageDigest())) {
        throw new IllegalStateException("Requested generation or Matching image is fenced");
      }
    } else {
      final var verified = new KafkaRetainedSourceVerifier()
          .verify(bootstrap, generation, matchingImage, timeout);
      pinFresh(database, verified);
    }
    // The pinned identity and exact physical histories are rechecked after the PG pin.
    new KafkaRetainedHistoryVerifier().verify(bootstrap, database, timeout);
  }

  private static boolean hasPinnedGeneration(DataSource database) throws SQLException {
    try (var connection = database.getConnection();
        var query = connection.prepareStatement(
            "SELECT 1 FROM unified_market_data.unified_generation WHERE singleton=TRUE")) {
      query.setQueryTimeout(2);
      try (var rows = query.executeQuery()) {
        return rows.next();
      }
    }
  }

  private static void pinFresh(DataSource database, VerifiedSourceBoundary verified)
      throws SQLException {
    try (var connection = database.getConnection()) {
      connection.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
      connection.setAutoCommit(false);
      try {
        // Pinning is a short PostgreSQL transaction after Kafka proof, not an
        // indefinite wait for a concurrent generation writer.
        try (var bounds = connection.createStatement()) {
          bounds.execute("SET LOCAL lock_timeout = '2s'");
          bounds.execute("SET LOCAL statement_timeout = '5s'");
          bounds.execute("SET LOCAL transaction_timeout = '10s'");
        }
        new JdbcUnifiedSourceLedger().pinVerifiedGeneration(connection, verified);
        connection.commit();
      } catch (SQLException | RuntimeException failure) {
        try {
          connection.rollback();
        } catch (SQLException rollback) {
          failure.addSuppressed(rollback);
        }
        throw failure;
      }
    }
  }
}
