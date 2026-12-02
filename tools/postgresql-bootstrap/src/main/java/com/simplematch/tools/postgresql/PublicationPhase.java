package com.simplematch.tools.postgresql;

import com.simplematch.tools.postgresql.PostgresBootstrap.RunOwnership;
import com.simplematch.tools.postgresql.PostgresPublications.Outbox;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;

/** Transaction boundary for all-or-nothing privileged CDC publication provisioning. */
final class PublicationPhase {
  private PublicationPhase() {}

  static void run(Connection administrator, RunOwnership ownership, boolean provision)
      throws SQLException {
    Objects.requireNonNull(administrator);
    Objects.requireNonNull(ownership);
    if (!administrator.getAutoCommit()) {
      throw new IllegalArgumentException("Publication phase needs an auto-commit session");
    }
    administrator.setAutoCommit(false);
    try {
      PublicationCatalog.verifyEnvironment(administrator, ownership);
      PublicationRights.verifyRoles(administrator, ownership);
      installOrVerify(administrator, provision);
      PublicationCatalog.requireExactPublications(administrator);
      PublicationRights.verifyTables(administrator, true);
      administrator.commit();
    } catch (SQLException | RuntimeException failure) {
      rejectWithRollback(administrator, failure);
    } finally {
      administrator.setAutoCommit(true);
    }
  }

  private static void installOrVerify(Connection admin, boolean provision) throws SQLException {
    final long existing = BootstrapSql.count(admin,
        "SELECT count(*) FROM pg_publication");
    if (existing == 0 && provision) {
      PublicationRights.verifyTables(admin, false);
      for (var outbox : PostgresPublications.OUTBOXES) {
        createPublicationAndGrant(admin, outbox);
      }
    } else if (existing != PostgresPublications.OUTBOXES.size()) {
      throw new IllegalStateException("Critical CDC publication inventory mismatch");
    }
  }

  private static void createPublicationAndGrant(Connection admin, Outbox outbox)
      throws SQLException {
    try (var statement = admin.createStatement()) {
      statement.execute("GRANT SELECT ON TABLE \"" + outbox.schema()
          + "\".\"outbox\" TO \"" + outbox.cdc().role() + "\"");
      statement.execute("CREATE PUBLICATION \"" + outbox.publication()
          + "\" FOR TABLE \"" + outbox.schema()
          + "\".\"outbox\" WITH (publish = 'insert')");
    }
  }

  private static void rejectWithRollback(Connection admin, Exception failure)
      throws SQLException {
    try {
      admin.rollback();
    } catch (SQLException rollbackFailure) {
      failure.addSuppressed(new SQLException("Publication rollback failed (SQLSTATE "
          + rollbackFailure.getSQLState() + ")", rollbackFailure.getSQLState()));
    }
    if (failure instanceof SQLException sql) {
      throw new SQLException("PostgreSQL publication rejected (SQLSTATE "
          + sql.getSQLState() + ")", sql.getSQLState());
    }
    throw new IllegalStateException("PostgreSQL publication rejected", failure);
  }
}
