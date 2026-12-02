package com.simplematch.tools.postgresql;

import com.simplematch.tools.postgresql.PostgresBootstrap.RunOwnership;
import com.simplematch.tools.postgresql.PostgresPublications.Outbox;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;

/** Exact CDC REPLICATION attributes, inherited privileges and Outbox SQL access checks. */
final class PublicationRights {
  private PublicationRights() {}

  static void verifyRoles(Connection admin, RunOwnership ownership) throws SQLException {
    for (var outbox : PostgresPublications.OUTBOXES) {
      verifyCdcRole(admin, ownership, outbox);
    }
  }

  static void verifyTables(Connection admin, boolean installed) throws SQLException {
    for (var outbox : PostgresPublications.OUTBOXES) {
      verifyAccess(admin, outbox, installed);
    }
  }

  private static void verifyCdcRole(Connection admin, RunOwnership ownership, Outbox outbox)
      throws SQLException {
    final String role = outbox.cdc().role();
    verifyRoleAttributes(admin, role);
    verifyDatabaseAuthority(admin, role, ownership);
    verifySchemaAuthority(admin, role, outbox.schema());
  }

  private static void verifyRoleAttributes(Connection admin, String role) throws SQLException {
    final String sql = "SELECT rolcanlogin, rolreplication, rolsuper, rolcreatedb, "
        + "rolcreaterole, rolbypassrls, rolinherit FROM pg_roles WHERE rolname=?";
    try (var query = admin.prepareStatement(sql)) {
      query.setString(1, role);
      try (var rows = query.executeQuery()) {
        if (!rows.next() || !safeCdcAttributes(rows) || rows.next()) {
          throw new IllegalStateException("Unsafe critical CDC login attributes");
        }
      }
    }
  }

  private static boolean safeCdcAttributes(ResultSet rows) throws SQLException {
    return rows.getBoolean(1) && rows.getBoolean(2) && !rows.getBoolean(3)
        && !rows.getBoolean(4) && !rows.getBoolean(5) && !rows.getBoolean(6)
        && !rows.getBoolean(7);
  }

  private static void verifyDatabaseAuthority(Connection admin, String role,
      RunOwnership ownership) throws SQLException {
    if (BootstrapSql.exists(admin,
        "SELECT EXISTS(SELECT 1 FROM pg_auth_members m JOIN pg_roles r "
            + "ON m.member=r.oid OR m.roleid=r.oid WHERE r.rolname=?)", role)
        || BootstrapSql.exists(admin, "SELECT has_database_privilege(?,?,'CREATE')",
            role, ownership.database())
        || BootstrapSql.exists(admin, "SELECT has_database_privilege(?,?,'TEMPORARY')",
            role, ownership.database())
        || !BootstrapSql.exists(admin, "SELECT has_database_privilege(?,?,'CONNECT')",
            role, ownership.database())) {
      throw new IllegalStateException("Unsafe critical CDC database authority");
    }
  }

  private static void verifySchemaAuthority(Connection admin, String role, String ownSchema)
      throws SQLException {
    final String sql = "SELECT n.nspname, has_schema_privilege(?,n.oid,'CREATE'), "
        + "has_schema_privilege(?,n.oid,'USAGE') FROM pg_namespace n";
    try (var query = admin.prepareStatement(sql)) {
      query.setString(1, role);
      query.setString(2, role);
      try (var rows = query.executeQuery()) {
        while (rows.next()) {
          if (PublicationNonTableRights.unsafeSchemaAuthority(
              rows.getString(1), rows.getBoolean(2), rows.getBoolean(3), ownSchema)) {
            throw new IllegalStateException("Unexpected critical CDC schema authority");
          }
        }
      }
    }
  }

  private static void verifyAccess(Connection admin, Outbox outbox, boolean installed)
      throws SQLException {
    final String query = "SELECT n.nspname, c.relname, "
        + "has_table_privilege(?,c.oid,'SELECT'), "
        + "has_table_privilege(?,c.oid,'INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER') "
        + "FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
        + "WHERE c.relkind IN ('r','p','v','m','f')";
    try (var statement = admin.prepareStatement(query)) {
      statement.setString(1, outbox.cdc().role());
      statement.setString(2, outbox.cdc().role());
      try (var rows = statement.executeQuery()) {
        while (rows.next()) {
          if (PublicationNonTableRights.systemSchema(rows.getString(1))) {
            continue;
          }
          final boolean permitted = installed && outbox.schema().equals(rows.getString(1))
              && "outbox".equals(rows.getString(2));
          if (rows.getBoolean(3) != permitted || rows.getBoolean(4)) {
            throw new IllegalStateException("Unexpected critical CDC table authority");
          }
        }
      }
    }
    verifyExactTableGrants(admin, outbox);
    verifyNoColumnGrants(admin, outbox.cdc().role());
    PublicationNonTableRights.verifyNoSequenceGrants(admin, outbox.cdc().role());
  }

  private static void verifyExactTableGrants(Connection admin, Outbox outbox)
      throws SQLException {
    final String sql = "SELECT n.nspname, c.relname, grants.grantee, "
        + "grants.privilege_type, grants.is_grantable "
        + "FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
        + "CROSS JOIN LATERAL aclexplode(c.relacl) grants "
        + "WHERE c.relkind IN ('r','p','v','m','f') "
        + "AND (grants.grantee=0 OR grants.grantee=("
        + "SELECT oid FROM pg_roles WHERE rolname=?))";
    try (var query = admin.prepareStatement(sql)) {
      query.setString(1, outbox.cdc().role());
      try (var rows = query.executeQuery()) {
        while (rows.next()) {
          if (PublicationNonTableRights.systemSchema(rows.getString(1))) {
            continue;
          }
          if (rows.getLong(3) == 0 || !outbox.schema().equals(rows.getString(1))
              || !"outbox".equals(rows.getString(2))
              || !"SELECT".equals(rows.getString(4)) || rows.getBoolean(5)) {
            throw new IllegalStateException("Unexpected critical CDC relation grant");
          }
        }
      }
    }
  }

  private static void verifyNoColumnGrants(Connection admin, String role) throws SQLException {
    final String sql = "SELECT n.nspname FROM pg_attribute a "
        + "JOIN pg_class c ON c.oid=a.attrelid "
        + "JOIN pg_namespace n ON n.oid=c.relnamespace "
        + "CROSS JOIN LATERAL aclexplode(a.attacl) granted "
        + "WHERE (granted.grantee=0 OR granted.grantee=("
        + "SELECT oid FROM pg_roles WHERE rolname=?)) "
        + "AND a.attnum>0 AND NOT a.attisdropped";
    try (var query = admin.prepareStatement(sql)) {
      query.setString(1, role);
      try (var rows = query.executeQuery()) {
        while (rows.next()) {
          if (!PublicationNonTableRights.systemSchema(rows.getString(1))) {
            throw new IllegalStateException("Unexpected critical CDC column-level authority");
          }
        }
      }
    }
  }
}
