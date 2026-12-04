package com.simplematch.tools.postgresql;

import com.simplematch.tools.postgresql.PostgresBootstrap.Principal;
import com.simplematch.tools.postgresql.PostgresBootstrap.RunOwnership;
import com.simplematch.tools.postgresql.PostgresMigration.Owner;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;

/** Enforces owner-bound identities, nonescalatable roles and an empty first-install schema. */
final class MigrationSchemaGuard {
  private MigrationSchemaGuard() {}

  static void verifyRoleIdentity(
      final Connection connection, final String role, final String schema,
      final RunOwnership ownership, final boolean migrator) throws SQLException {
    try (var sql = connection.prepareStatement(
        "SELECT current_database(), current_setting('cluster_name'), "
            + "system_identifier::text, current_user, session_user, "
            + "has_schema_privilege(current_user, ?, 'USAGE'), "
            + "has_schema_privilege(current_user, ?, 'CREATE'), "
            + "has_database_privilege(current_user, current_database(), 'CREATE') "
            + "FROM pg_catalog.pg_control_system()")) {
      sql.setString(1, schema);
      sql.setString(2, schema);
      try (var rows = sql.executeQuery()) {
        if (!rows.next() || !matchingCluster(rows, ownership)
            || !matchingLogin(rows, role, migrator)) {
          throw new IllegalStateException("Incorrect PostgreSQL migration principal");
        }
      }
    }
  }

  private static boolean matchingCluster(final ResultSet rows, final RunOwnership ownership)
      throws SQLException {
    return ownership.database().equals(rows.getString(1))
        && ownership.database().equals(rows.getString(2))
        && ownership.systemIdentifier().equals(rows.getString(3));
  }

  private static boolean matchingLogin(
      final ResultSet rows, final String role, final boolean migrator)
      throws SQLException {
    return role.equals(rows.getString(4)) && role.equals(rows.getString(5))
        && rows.getBoolean(6) && rows.getBoolean(7) == migrator
        && !rows.getBoolean(8);
  }

  static void verifyRoleBoundaries(final Connection ownerConnection, final Owner owner)
      throws SQLException {
    final String query = "SELECT (SELECT pg_get_userbyid(nspowner) FROM pg_namespace "
        + "WHERE nspname=?), (SELECT count(*) FROM pg_auth_members m "
        + "JOIN pg_roles r ON r.oid=m.member OR r.oid=m.roleid "
        + "WHERE r.rolname IN (?,?)), "
        + "(SELECT count(*) FROM pg_roles WHERE rolname IN (?,?) "
        + "AND (rolsuper OR rolcreatedb OR rolcreaterole OR rolreplication OR rolbypassrls))";
    try (var sql = ownerConnection.prepareStatement(query)) {
      sql.setString(1, owner.schema());
      sql.setString(2, owner.migratorRole());
      sql.setString(3, owner.runtimeRole());
      sql.setString(4, owner.migratorRole());
      sql.setString(5, owner.runtimeRole());
      try (var rows = sql.executeQuery()) {
        if (!rows.next() || !owner.migratorRole().equals(rows.getString(1))
            || rows.getLong(2) != 0 || rows.getLong(3) != 0) {
          throw new IllegalStateException("PostgreSQL schema owner or role authority drift");
        }
      }
    }
    verifySchemaGrants(ownerConnection, owner);
    verifyCrossSchemaBoundaries(ownerConnection, owner);
    MigrationReservedBoundaryVerifier.verify(ownerConnection);
  }

  private static void verifyCrossSchemaBoundaries(final Connection connection, final Owner owner)
      throws SQLException {
    final String query = "SELECT n.nspname, "
        + "has_schema_privilege(?, n.oid, 'USAGE'), "
        + "has_schema_privilege(?, n.oid, 'CREATE'), "
        + "has_schema_privilege(?, n.oid, 'USAGE'), "
        + "has_schema_privilege(?, n.oid, 'CREATE') "
        + "FROM pg_namespace n WHERE n.nspname=ANY (?)";
    final String[] schemas = Arrays.stream(Owner.values()).map(Owner::schema)
        .toArray(String[]::new);
    final Set<String> unseen = new HashSet<>(Arrays.asList(schemas));
    final var names = connection.createArrayOf("text", schemas);
    try (var sql = connection.prepareStatement(query)) {
      sql.setString(1, owner.migratorRole());
      sql.setString(2, owner.migratorRole());
      sql.setString(3, owner.runtimeRole());
      sql.setString(4, owner.runtimeRole());
      sql.setArray(5, names);
      try (var rows = sql.executeQuery()) {
        while (rows.next()) {
          verifyCrossSchemaRow(rows, owner, unseen);
        }
      }
    } finally {
      names.free();
    }
    if (!unseen.isEmpty()) {
      throw new IllegalStateException("Missing retained service schema");
    }
  }

  private static void verifyCrossSchemaRow(final ResultSet rows, final Owner owner,
      final Set<String> unseen) throws SQLException {
    final String schema = rows.getString(1);
    if (!unseen.remove(schema) || (!owner.schema().equals(schema)
        && (rows.getBoolean(2) || rows.getBoolean(3)
            || rows.getBoolean(4) || rows.getBoolean(5)))) {
      throw new IllegalStateException("Cross-schema PostgreSQL role privilege drift");
    }
  }

  private static void verifySchemaGrants(final Connection connection, final Owner owner)
      throws SQLException {
    final String query = "SELECT CASE WHEN a.grantee=0 THEN 'PUBLIC' "
        + "ELSE pg_get_userbyid(a.grantee) END, a.privilege_type, a.is_grantable "
        + "FROM pg_namespace n CROSS JOIN LATERAL aclexplode(n.nspacl) a "
        + "WHERE n.nspname=? AND a.grantee<>n.nspowner";
    boolean runtimeHasUsage = false;
    try (var sql = connection.prepareStatement(query)) {
      sql.setString(1, owner.schema());
      try (var rows = sql.executeQuery()) {
        while (rows.next()) {
          if (rows.getBoolean(3) || !"USAGE".equals(rows.getString(2))
              || !approvedSchemaLogin(owner, rows.getString(1))) {
            throw new IllegalStateException("Unexpected PostgreSQL service schema grant");
          }
          runtimeHasUsage |= owner.runtimeRole().equals(rows.getString(1));
        }
      }
    }
    if (!runtimeHasUsage) {
      throw new IllegalStateException("Missing Runtime schema USAGE grant");
    }
  }

  private static boolean approvedSchemaLogin(final Owner owner, final String grantee) {
    for (var principal : Principal.values()) {
      if (principal.schema().equals(owner.schema())
          && !principal.role().equals(owner.migratorRole())
          && principal.role().equals(grantee)) {
        return true;
      }
    }
    return false;
  }

  static boolean historyExists(final Connection connection, final Owner owner) throws SQLException {
    try (var sql = connection.prepareStatement(
        "SELECT EXISTS (SELECT 1 FROM pg_class c "
            + "JOIN pg_namespace n ON n.oid=c.relnamespace "
            + "WHERE n.nspname=? AND c.relname='flyway_schema_history' "
            + "AND c.relkind='r' AND c.relowner=(SELECT oid FROM pg_roles WHERE rolname=?))")) {
      sql.setString(1, owner.schema());
      sql.setString(2, owner.migratorRole());
      try (var rows = sql.executeQuery()) {
        if (!rows.next()) {
          throw new IllegalStateException("Missing Flyway catalog evidence");
        }
        return rows.getBoolean(1);
      }
    }
  }

  static void requireEmptySchema(final Connection migrator, final String schema)
      throws SQLException {
    final String query = "SELECT (SELECT count(*) FROM pg_class c "
        + "JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=?) + "
        + "(SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace "
        + "WHERE n.nspname=?) + "
        + "(SELECT count(*) FROM pg_type t JOIN pg_namespace n ON n.oid=t.typnamespace "
        + "WHERE n.nspname=?) + "
        + "(SELECT count(*) FROM pg_depend d JOIN pg_namespace n ON n.oid=d.refobjid "
        + "WHERE d.refclassid='pg_namespace'::regclass AND d.refobjsubid=0 "
        + "AND n.nspname=?)";
    try (var sql = migrator.prepareStatement(query)) {
      sql.setString(1, schema);
      sql.setString(2, schema);
      sql.setString(3, schema);
      sql.setString(4, schema);
      try (var rows = sql.executeQuery()) {
        if (!rows.next() || rows.getLong(1) != 0) {
          throw new IllegalStateException("Unexpected preexisting service schema objects");
        }
      }
    }
  }
}
