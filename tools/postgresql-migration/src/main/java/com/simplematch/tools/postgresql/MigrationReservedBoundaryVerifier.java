package com.simplematch.tools.postgresql;

import com.simplematch.tools.postgresql.PostgresBootstrap.Principal;
import java.sql.Array;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Arrays;

/** Rejects unexpected reserved-schema and database privileges, including ACL grant options. */
final class MigrationReservedBoundaryVerifier {
  private MigrationReservedBoundaryVerifier() {}

  static void verify(final Connection connection) throws SQLException {
    final String query = "SELECT (SELECT count(*) FROM pg_namespace WHERE nspname NOT IN "
        + "('pg_catalog','pg_toast','information_schema','public',"
        + "'simplematch_bootstrap','risk_service','account_service',"
        + "'persistence','query_service','quickfix_gateway','unified_market_data') "
        + "AND NOT starts_with(nspname, 'pg_temp_') "
        + "AND NOT starts_with(nspname, 'pg_toast_temp_')), "
        + "(SELECT count(*) FROM pg_namespace "
        + "WHERE nspname IN ('public','simplematch_bootstrap')), "
        + "count(*), count(*) FILTER (WHERE "
        + "NOT has_database_privilege(r.oid, current_database(), 'CONNECT') "
        + "OR has_database_privilege(r.oid, current_database(), 'CREATE') "
        + "OR has_database_privilege(r.oid, current_database(), 'TEMPORARY') "
        + "OR EXISTS (SELECT 1 FROM pg_namespace n "
        + "WHERE n.nspname IN ('public','simplematch_bootstrap') "
        + "AND (has_schema_privilege(r.oid, n.oid, 'USAGE') "
        + "OR has_schema_privilege(r.oid, n.oid, 'CREATE')))) "
        + "FROM pg_roles r WHERE r.rolname = ANY (?)";
    final String[] roles = Arrays.stream(Principal.values()).map(Principal::role)
        .toArray(String[]::new);
    final var names = connection.createArrayOf("text", roles);
    try (var sql = connection.prepareStatement(query)) {
      sql.setArray(1, names);
      try (var rows = sql.executeQuery()) {
        if (!rows.next() || rows.getLong(1) != 0 || rows.getLong(2) != 2
            || rows.getLong(3) != roles.length || rows.getLong(4) != 0) {
          throw new IllegalStateException("Reserved PostgreSQL privileges changed");
        }
      }
      verifyExactAcl(connection, names);
    } finally {
      names.free();
    }
  }

  private static void verifyExactAcl(final Connection connection, final Array principals)
      throws SQLException {
    final String query = "SELECT (SELECT count(*) FROM pg_database d "
        + "CROSS JOIN LATERAL aclexplode(d.datacl) a "
        + "LEFT JOIN pg_roles grantee ON grantee.oid=a.grantee "
        + "WHERE d.datname=current_database() AND a.grantee<>d.datdba "
        + "AND (a.privilege_type <> 'CONNECT' OR a.is_grantable "
        + "OR grantee.rolname IS NULL OR grantee.rolname <> ALL (?))), "
        + "(SELECT count(*) FROM pg_namespace n "
        + "CROSS JOIN LATERAL aclexplode(n.nspacl) a "
        + "WHERE n.nspname IN ('public','simplematch_bootstrap') "
        + "AND a.grantee<>n.nspowner)";
    try (var sql = connection.prepareStatement(query)) {
      sql.setArray(1, principals);
      try (var rows = sql.executeQuery()) {
        if (!rows.next() || rows.getLong(1) != 0 || rows.getLong(2) != 0) {
          throw new IllegalStateException("Reserved PostgreSQL ACL changed");
        }
      }
    }
  }
}
