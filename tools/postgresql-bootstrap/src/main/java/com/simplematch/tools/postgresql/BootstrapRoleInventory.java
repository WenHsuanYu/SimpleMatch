package com.simplematch.tools.postgresql;

import com.simplematch.tools.postgresql.PostgresBootstrap.Principal;
import com.simplematch.tools.postgresql.PostgresBootstrap.RunOwnership;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.EnumMap;

/** Creates only named logins and ensures no role can inherit or assume another identity. */
final class BootstrapRoleInventory {
  private BootstrapRoleInventory() {}

  static void create(Connection admin, RunOwnership ownership,
      EnumMap<Principal, char[]> passwords) throws SQLException {
    for (var principal : Principal.values()) {
      try (var statement = admin.createStatement()) {
        statement.execute("CREATE ROLE \"" + principal.role() + "\" LOGIN "
            + "NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS NOINHERIT "
            + (principal.cdc() ? "REPLICATION" : "NOREPLICATION") + " PASSWORD NULL");
        final String verifier = ScramVerifier.generate(passwords.get(principal));
        statement.execute("ALTER ROLE \"" + principal.role() + "\" PASSWORD '" + verifier + "'");
        statement.execute("GRANT CONNECT ON DATABASE \"" + ownership.database()
            + "\" TO \"" + principal.role() + "\"");
      }
    }
  }

  static void verify(Connection admin, RunOwnership ownership,
      EnumMap<Principal, char[]> passwords) throws SQLException {
    verifyClusterRoleCount(admin, false);
    for (var principal : Principal.values()) {
      verifyRole(admin, principal, passwords.get(principal));
      verifyMembership(admin, principal);
      verifyDatabaseAccess(admin, principal, ownership);
    }
    verifyDatabaseAcl(admin, ownership);
  }

  private static void verifyDatabaseAcl(Connection admin, RunOwnership ownership)
      throws SQLException {
    final String sql = "SELECT coalesce(r.rolname, 'PUBLIC'), a.privilege_type, "
        + "a.grantee=d.datdba, a.is_grantable FROM pg_database d "
        + "CROSS JOIN LATERAL aclexplode(d.datacl) a "
        + "LEFT JOIN pg_roles r ON r.oid=a.grantee WHERE d.datname=?";
    try (var statement = admin.prepareStatement(sql)) {
      statement.setString(1, ownership.database());
      try (var rows = statement.executeQuery()) {
        while (rows.next()) {
          if (!rows.getBoolean(3)
              && (rows.getBoolean(4) || !"CONNECT".equals(rows.getString(2))
                  || !isServiceRole(rows.getString(1)))) {
            throw new IllegalStateException("Unexpected database ACL");
          }
        }
      }
    }
  }

  private static boolean isServiceRole(String name) {
    for (var principal : Principal.values()) {
      if (principal.role().equals(name)) {
        return true;
      }
    }
    return false;
  }

  static void verifyClusterRoleCount(Connection admin, boolean fresh) throws SQLException {
    final int expected = fresh ? 1 : 1 + Principal.values().length;
    final long actual = BootstrapSql.count(admin,
        "SELECT count(*) FROM pg_roles WHERE rolname NOT LIKE 'pg\\_%' ESCAPE '\\'");
    if (actual != expected) {
      throw new IllegalStateException("Unexpected cluster-wide PostgreSQL role inventory");
    }
  }

  private static void verifyRole(Connection admin, Principal principal, char[] password)
      throws SQLException {
    try (var query = admin.prepareStatement(
        "SELECT rolcanlogin, rolsuper, rolcreatedb, rolcreaterole, rolreplication, "
            + "rolbypassrls, rolinherit, rolconnlimit, rolvaliduntil, "
            + "(SELECT rolpassword FROM pg_authid WHERE rolname=?) "
            + "FROM pg_roles WHERE rolname=?")) {
      query.setString(1, principal.role());
      query.setString(2, principal.role());
      try (var rows = query.executeQuery()) {
        if (!rows.next() || !matchesAttributes(rows, principal, password)) {
          throw new IllegalStateException("PostgreSQL role inventory mismatch");
        }
      }
    }
  }

  private static boolean matchesAttributes(ResultSet rows, Principal principal, char[] password)
      throws SQLException {
    final boolean normalLogin = rows.getBoolean(1)
        && !rows.getBoolean(2) && !rows.getBoolean(3) && !rows.getBoolean(4);
    final boolean noEscalation = rows.getBoolean(5) == principal.cdc()
        && !rows.getBoolean(6) && !rows.getBoolean(7);
    final boolean normalLimits = rows.getInt(8) == -1 && rows.getObject(9) == null;
    return normalLogin && noEscalation && normalLimits
        && ScramVerifier.matches(password, rows.getString(10));
  }

  private static void verifyMembership(Connection admin, Principal principal) throws SQLException {
    try (var query = admin.prepareStatement(
        "SELECT count(*) FROM pg_auth_members m JOIN pg_roles r "
            + "ON m.member=r.oid OR m.roleid=r.oid WHERE r.rolname=?")) {
      query.setString(1, principal.role());
      try (var rows = query.executeQuery()) {
        if (!rows.next() || rows.getLong(1) != 0) {
          throw new IllegalStateException("Unexpected role membership");
        }
      }
    }
  }

  private static void verifyDatabaseAccess(Connection admin, Principal principal,
      RunOwnership ownership) throws SQLException {
    final boolean canConnect = BootstrapSql.exists(admin,
        "SELECT has_database_privilege(?, ?, 'CONNECT')",
        principal.role(), ownership.database());
    final boolean canCreate = BootstrapSql.exists(admin,
        "SELECT has_database_privilege(?, ?, 'CREATE')",
        principal.role(), ownership.database());
    final boolean canCreateTemp = BootstrapSql.exists(admin,
        "SELECT has_database_privilege(?, ?, 'TEMPORARY')",
        principal.role(), ownership.database());
    if (!canConnect || canCreate || canCreateTemp) {
      throw new IllegalStateException("Unexpected database privilege");
    }
  }
}
