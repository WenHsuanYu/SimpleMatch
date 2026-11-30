package com.simplematch.tools.postgresql;

import com.simplematch.tools.postgresql.PostgresBootstrap.Principal;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;

/** Owns the empty service schema boundary and initial PUBLIC/default-privilege restrictions. */
final class BootstrapSchemaInventory {
  private static final List<Principal> MIGRATORS = List.of(
      Principal.RISK_MIGRATOR,
      Principal.ACCOUNT_MIGRATOR,
      Principal.PERSISTENCE_MIGRATOR,
      Principal.QUERY_MIGRATOR,
      Principal.QUICKFIX_MIGRATOR,
      Principal.UNIFIED_MIGRATOR);

  private BootstrapSchemaInventory() {}

  static void create(Connection admin) throws SQLException {
    for (var migrator : MIGRATORS) {
      try (var statement = admin.createStatement()) {
        statement.execute("CREATE SCHEMA \"" + migrator.schema() + "\" "
            + "AUTHORIZATION \"" + migrator.role() + "\"");
        statement.execute("REVOKE ALL ON SCHEMA \"" + migrator.schema() + "\" FROM PUBLIC");
        statement.execute("ALTER DEFAULT PRIVILEGES FOR ROLE \"" + migrator.role()
            + "\" REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC");
      }
    }
    for (var principal : Principal.values()) {
      if (!principal.migrator()) {
        try (var statement = admin.createStatement()) {
          statement.execute("GRANT USAGE ON SCHEMA \"" + principal.schema()
              + "\" TO \"" + principal.role() + "\"");
        }
      }
    }
  }

  static void verify(Connection admin) throws SQLException {
    BootstrapReservedSchemas.verify(admin);
    if (BootstrapSql.count(admin, "SELECT count(*) FROM pg_default_acl") != MIGRATORS.size()) {
      throw new IllegalStateException("Unexpected PostgreSQL default privileges");
    }
    for (var migrator : MIGRATORS) {
      verifySchemaOwner(admin, migrator);
      verifyPublicGrants(admin, migrator);
      verifyDefaultPrivileges(admin, migrator);
    }
    for (var principal : Principal.values()) {
      verifyPrincipalAccess(admin, principal);
    }
  }

  private static void verifySchemaOwner(Connection admin, Principal migrator)
      throws SQLException {
    try (var query = admin.prepareStatement(
        "SELECT r.rolname FROM pg_namespace n JOIN pg_roles r ON r.oid=n.nspowner "
            + "WHERE n.nspname=?")) {
      query.setString(1, migrator.schema());
      try (var rows = query.executeQuery()) {
        if (!rows.next() || !migrator.role().equals(rows.getString(1))) {
          throw new IllegalStateException("Service schema owner mismatch");
        }
      }
    }
  }

  private static void verifyPublicGrants(Connection admin, Principal migrator)
      throws SQLException {
    try (var query = admin.prepareStatement(
        "SELECT coalesce(r.rolname,'PUBLIC'), a.privilege_type, a.is_grantable "
            + "FROM pg_namespace n CROSS JOIN LATERAL aclexplode(n.nspacl) a "
            + "LEFT JOIN pg_roles r ON r.oid=a.grantee "
            + "WHERE n.nspname=? AND a.grantee<>n.nspowner")) {
      query.setString(1, migrator.schema());
      try (var rows = query.executeQuery()) {
        while (rows.next()) {
          final String grantee = rows.getString(1);
          final String privilege = rows.getString(2);
          if (rows.getBoolean(3) || !expectedSchemaGrant(migrator, grantee, privilege)) {
            throw new IllegalStateException("Unexpected service schema grant");
          }
        }
      }
    }
  }

  private static boolean expectedSchemaGrant(Principal migrator, String grantee,
      String privilege) {
    if (!"USAGE".equals(privilege)) {
      return false;
    }
    for (var principal : Principal.values()) {
      if (!principal.migrator() && principal.schema().equals(migrator.schema())
          && principal.role().equals(grantee)) {
        return true;
      }
    }
    return false;
  }

  private static void verifyDefaultPrivileges(Connection admin, Principal migrator)
      throws SQLException {
    final String sql = "SELECT EXISTS(SELECT 1 FROM pg_default_acl d "
        + "JOIN pg_roles r ON r.oid=d.defaclrole "
        + "WHERE r.rolname=? AND d.defaclnamespace=0 "
        + "AND d.defaclobjtype='f' AND NOT EXISTS "
        + "(SELECT 1 FROM aclexplode(d.defaclacl) a "
        + "WHERE a.grantee<>d.defaclrole))";
    if (!BootstrapSql.exists(admin, sql, migrator.role())) {
      throw new IllegalStateException("Function defaults are not restricted");
    }
  }

  private static void verifyPrincipalAccess(Connection admin, Principal principal)
      throws SQLException {
    for (var migrator : MIGRATORS) {
      final boolean isOwnSchema = principal.schema().equals(migrator.schema());
      final boolean usage = BootstrapSql.exists(admin,
          "SELECT has_schema_privilege(?, ?, 'USAGE')",
          principal.role(), migrator.schema());
      final boolean create = BootstrapSql.exists(admin,
          "SELECT has_schema_privilege(?, ?, 'CREATE')",
          principal.role(), migrator.schema());
      if (usage != isOwnSchema || create != (principal == migrator)) {
        throw new IllegalStateException("Cross-service schema access");
      }
    }
  }
}
