package com.simplematch.tools.postgresql;

import com.simplematch.tools.postgresql.PostgresMigration.Owner;
import com.simplematch.tools.postgresql.PostgresMigration.Policy;
import com.simplematch.tools.postgresql.PostgresMigration.SequencePrivilege;
import com.simplematch.tools.postgresql.PostgresMigration.TablePrivilege;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Set;

/** Checks effective privileges through the actual authenticated Runtime connection. */
final class MigrationEffectivePrivileges {
  private MigrationEffectivePrivileges() {}

  static void verifyEffective(final Connection runtime, final Owner owner, final Policy policy)
      throws SQLException {
    requirePrivilege(runtime, "SELECT has_schema_privilege(current_user, ?, 'USAGE')",
        owner.schema(), null, true);
    verifyRuntimeTable(runtime, owner, "flyway_schema_history", Set.of());
    for (var table : policy.tables()) {
      verifyRuntimeTable(runtime, owner, table.name(),
          MigrationCatalogVerifier.names(table.privileges()));
    }
    for (var sequence : policy.sequences()) {
      for (SequencePrivilege privilege : SequencePrivilege.values()) {
        requirePrivilege(runtime, "SELECT has_sequence_privilege(current_user, ?, ?)",
            SqlIdentifiers.qualified(owner.schema(), sequence.name()), privilege.name(),
            sequence.privileges().contains(privilege));
      }
    }
    for (var function : policy.functions()) {
      requirePrivilege(runtime, "SELECT has_function_privilege(current_user, ?, 'EXECUTE')",
          owner.schema() + "." + function.signature(), null, true);
    }
    try (var sql = runtime.prepareStatement(
        "SELECT has_schema_privilege(current_user, ?, 'CREATE')")) {
      sql.setString(1, owner.schema());
      try (var rows = sql.executeQuery()) {
        if (!rows.next() || rows.getBoolean(1)) {
          throw new IllegalStateException("Runtime has owner DDL authority");
        }
      }
    }
  }

  private static void verifyRuntimeTable(
      final Connection runtime, final Owner owner, final String table,
      final Set<String> privileges) throws SQLException {
    for (TablePrivilege privilege : TablePrivilege.values()) {
      requirePrivilege(runtime, "SELECT has_table_privilege(current_user, ?, ?)",
          SqlIdentifiers.qualified(owner.schema(), table), privilege.name(),
          privileges.contains(privilege.name()));
    }
    requirePrivilege(runtime, "SELECT has_table_privilege(current_user, ?, 'TRUNCATE')",
        SqlIdentifiers.qualified(owner.schema(), table), null, false);
  }

  private static void requirePrivilege(
      final Connection runtime, final String statement, final String name,
      final String privilege, final boolean expected) throws SQLException {
    try (var sql = runtime.prepareStatement(statement)) {
      sql.setString(1, name);
      if (privilege != null) {
        sql.setString(2, privilege);
      }
      try (var rows = sql.executeQuery()) {
        if (!rows.next() || rows.getBoolean(1) != expected) {
          throw new IllegalStateException("Effective Runtime privilege mismatch");
        }
      }
    }
  }
}
