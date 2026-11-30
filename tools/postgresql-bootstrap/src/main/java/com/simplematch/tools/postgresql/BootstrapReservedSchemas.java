package com.simplematch.tools.postgresql;

import com.simplematch.tools.postgresql.PostgresBootstrap.Principal;
import java.sql.Connection;
import java.sql.SQLException;

/** Verifies administrative schemas and rejects unrecognized schema inventory. */
final class BootstrapReservedSchemas {
  private BootstrapReservedSchemas() {}

  static void verify(Connection admin) throws SQLException {
    if (BootstrapSql.count(admin,
        "SELECT count(*) FROM pg_namespace WHERE nspname NOT IN "
            + "('pg_catalog','pg_toast','information_schema','public',"
            + "'simplematch_bootstrap','risk_service','account_service',"
            + "'persistence','query_service','quickfix_gateway','unified_market_data') "
            + "AND NOT starts_with(nspname, 'pg_temp_') "
            + "AND NOT starts_with(nspname, 'pg_toast_temp_')") != 0) {
      throw new IllegalStateException("Unexpected non-service schema");
    }
    verifyReservedSchema(admin, "public", "pg_database_owner");
    verifyReservedSchema(admin, BootstrapCatalog.METADATA_SCHEMA, null);
  }

  private static void verifyReservedSchema(Connection admin, String schema, String owner)
      throws SQLException {
    verifyOwner(admin, schema, owner);
    verifyAcl(admin, schema);
    verifyAccess(admin, schema);
  }

  private static void verifyOwner(Connection admin, String schema, String owner)
      throws SQLException {
    final String query = "SELECT pg_get_userbyid(nspowner) FROM pg_namespace WHERE nspname=?";
    try (var statement = admin.prepareStatement(query)) {
      statement.setString(1, schema);
      try (var rows = statement.executeQuery()) {
        if (!rows.next() || !(owner == null ? admin.getMetaData().getUserName() : owner)
            .equals(rows.getString(1))) {
          throw new IllegalStateException("Reserved schema owner mismatch");
        }
      }
    }
  }

  private static void verifyAcl(Connection admin, String schema) throws SQLException {
    if (BootstrapSql.exists(admin,
        "SELECT EXISTS(SELECT 1 FROM pg_namespace n, aclexplode(n.nspacl) a "
            + "WHERE n.nspname=? AND a.grantee<>n.nspowner)", schema)) {
      throw new IllegalStateException("Reserved schema ACL mismatch");
    }
  }

  private static void verifyAccess(Connection admin, String schema) throws SQLException {
    for (var principal : Principal.values()) {
      final boolean canUse = BootstrapSql.exists(admin,
          "SELECT has_schema_privilege(?, ?, 'USAGE')", principal.role(), schema);
      final boolean canCreate = BootstrapSql.exists(admin,
          "SELECT has_schema_privilege(?, ?, 'CREATE')", principal.role(), schema);
      if (canUse || canCreate) {
        throw new IllegalStateException("Unexpected service access to reserved schema");
      }
    }
  }
}
