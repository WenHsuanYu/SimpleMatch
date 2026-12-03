package com.simplematch.unifiedmarketdata.store;

import java.sql.Connection;
import java.sql.SQLException;
import org.postgresql.ds.PGSimpleDataSource;

/**
 * Database-scoped lifetime admission, distinct from the per-transaction source writer mutex.
 *
 * <p>Owns a dedicated, non-pooled PostgreSQL session until the reader and streams stop.
 * A lost session invalidates ownership; acquiring this lock alone does not prove that a
 * disconnected process has terminated its streams.
 */
final class UnifiedRuntimeOwnership implements AutoCloseable {
  private static final int LOCK_NAMESPACE = 0x554d4400; // UMD
  private static final int LIFETIME_LOCK = 1;
  private final Connection session;

  private UnifiedRuntimeOwnership(Connection session) {
    this.session = session;
  }

  /** Requires a direct physical connection, never a session returned to a pool on close. */
  static UnifiedRuntimeOwnership acquire(PGSimpleDataSource directDatabase) throws SQLException {
    final var session = directDatabase.getConnection();
    try (var query = session.prepareStatement("SELECT pg_try_advisory_lock(?, ?)")) {
      if (!session.getAutoCommit()) {
        throw new IllegalStateException(
            "Unified ownership requires a dedicated autocommit session");
      }
      query.setInt(1, LOCK_NAMESPACE);
      query.setInt(2, LIFETIME_LOCK);
      query.setQueryTimeout(2);
      try (var rows = query.executeQuery()) {
        if (!rows.next() || !rows.getBoolean(1)) {
          throw new IllegalStateException("Unified runtime or operator already owns this database");
        }
      }
      return new UnifiedRuntimeOwnership(session);
    } catch (SQLException | RuntimeException | Error failure) {
      try {
        session.close();
      } catch (SQLException cleanup) {
        failure.addSuppressed(cleanup);
      }
      throw failure;
    }
  }

  void requireAlive() throws SQLException {
    if (!session.isValid(2)) {
      throw new IllegalStateException("Unified runtime ownership session was lost");
    }
  }

  /** The maintenance transaction must use this same locked physical session. */
  Connection maintenanceSession() throws SQLException {
    try (var query = session.prepareStatement("SELECT session_user, current_user")) {
      query.setQueryTimeout(2);
      try (var identity = query.executeQuery()) {
        if (!identity.next()
            || !"unified_market_data_migrator".equals(identity.getString(1))
            || !"unified_market_data_migrator".equals(identity.getString(2))) {
          throw new IllegalStateException("Unified rebuild requires its dedicated migrator");
        }
      }
    }
    return session;
  }

  @Override
  public void close() throws SQLException {
    // Physical session termination releases the session advisory lock even on process exit.
    session.close();
  }
}
