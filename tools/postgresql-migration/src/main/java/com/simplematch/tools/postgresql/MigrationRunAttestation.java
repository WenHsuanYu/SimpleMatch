package com.simplematch.tools.postgresql;

import com.simplematch.tools.postgresql.PostgresBootstrap.RunOwnership;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;

/** Confirms the #274 database identity without relying on a client-controlled setting. */
final class MigrationRunAttestation {
  private MigrationRunAttestation() {}

  static void verify(final Connection administrator, final RunOwnership ownership)
      throws SQLException {
    final String query = "SELECT current_database(), system_identifier::text, "
        + "current_setting('cluster_name'), (SELECT source FROM pg_settings "
        + "WHERE name='cluster_name'), current_setting('is_superuser'), "
        + "(SELECT pg_get_userbyid(datdba) FROM pg_database WHERE datname=current_database()), "
        + "session_user, (SELECT count(*) FROM simplematch_bootstrap.identity "
        + "WHERE run_id=?::uuid AND database_name=current_database() "
        + "AND system_identifier=?), current_setting('server_version_num') "
        + "FROM pg_control_system()";
    try (var sql = administrator.prepareStatement(query)) {
      sql.setString(1, ownership.runId().toString());
      sql.setString(2, ownership.systemIdentifier());
      try (var rows = sql.executeQuery()) {
        if (!rows.next() || !verifiedRunIdentity(rows, ownership)
            || !verifiedClusterOwner(rows) || !verifiedBootstrap(rows)) {
          throw new IllegalStateException("Unattested PostgreSQL migration environment");
        }
      }
    }
  }

  private static boolean verifiedRunIdentity(final ResultSet rows, final RunOwnership ownership)
      throws SQLException {
    return ownership.database().equals(rows.getString(1))
        && ownership.systemIdentifier().equals(rows.getString(2))
        && ownership.database().equals(rows.getString(3));
  }

  private static boolean verifiedClusterOwner(final ResultSet rows) throws SQLException {
    return "command line".equals(rows.getString(4))
        && "on".equals(rows.getString(5))
        && rows.getString(6).equals(rows.getString(7));
  }

  private static boolean verifiedBootstrap(final ResultSet rows) throws SQLException {
    return rows.getLong(8) == 1 && "180004".equals(rows.getString(9));
  }
}
