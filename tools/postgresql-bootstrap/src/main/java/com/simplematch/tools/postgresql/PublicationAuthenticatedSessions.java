package com.simplematch.tools.postgresql;

import com.simplematch.tools.postgresql.PostgresBootstrap.Principal;
import com.simplematch.tools.postgresql.PostgresBootstrap.RunOwnership;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Objects;

/** Confirms actual CDC login roles against the run-owned server and their original Outbox. */
final class PublicationAuthenticatedSessions {
  private PublicationAuthenticatedSessions() {}

  static void verify(Connection session, Principal expected, RunOwnership ownership)
      throws SQLException {
    Objects.requireNonNull(session);
    Objects.requireNonNull(expected);
    Objects.requireNonNull(ownership);
    final String sql = "SELECT session_user, current_user, current_database(), "
        + "system_identifier::text, current_setting('is_superuser') "
        + "FROM pg_control_system()";
    try (var statement = session.createStatement(); var rows = statement.executeQuery(sql)) {
      if (!rows.next() || !correctIdentity(rows, expected, ownership) || rows.next()) {
        throw new IllegalStateException("Critical CDC authenticated identity mismatch");
      }
    }
    try (var statement = session.createStatement()) {
      // A real query demonstrates the connector login can SELECT its source;
      // the administrator catalog verifier separately rejects excess grants.
      try (var ignored = statement.executeQuery("SELECT 1 FROM \""
          + expected.schema() + "\".\"outbox\" LIMIT 1")) {
        // No rows are required; permissions are checked at statement execution.
      }
    }
  }

  private static boolean correctIdentity(ResultSet rows, Principal expected,
      RunOwnership ownership) throws SQLException {
    return expected.role().equals(rows.getString(1))
        && expected.role().equals(rows.getString(2))
        && ownership.database().equals(rows.getString(3))
        && ownership.systemIdentifier().equals(rows.getString(4))
        && "off".equals(rows.getString(5));
  }
}
