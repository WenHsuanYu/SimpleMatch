package com.simplematch.tools.postgresql;

import com.simplematch.tools.postgresql.PostgresBootstrap.Principal;
import com.simplematch.tools.postgresql.PostgresBootstrap.RunOwnership;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.EnumMap;

/** Coordinates the exact bootstrap metadata and PostgreSQL role/schema inventory. */
final class BootstrapCatalog {
  static final String METADATA_SCHEMA = "simplematch_bootstrap";

  private BootstrapCatalog() {}

  static void verifyFresh(Connection admin) throws SQLException {
    BootstrapRoleInventory.verifyClusterRoleCount(admin, true);
    if (BootstrapSql.count(admin,
        "SELECT count(*) FROM pg_namespace WHERE nspname NOT IN "
            + "('pg_catalog','pg_toast','information_schema','public') "
            + "AND NOT starts_with(nspname, 'pg_temp_') "
            + "AND NOT starts_with(nspname, 'pg_toast_temp_')") != 0) {
      throw new IllegalStateException("Database is not empty");
    }
    verifyPublicSchemaEmpty(admin);
    for (var principal : Principal.values()) {
      if (BootstrapSql.roleExists(admin, principal.role())) {
        throw new IllegalStateException("Existing unowned PostgreSQL role");
      }
    }
  }

  static void createFresh(Connection admin, RunOwnership ownership,
      EnumMap<Principal, char[]> passwords) throws SQLException {
    try (var statement = admin.createStatement()) {
      statement.execute("REVOKE ALL ON DATABASE \"" + ownership.database() + "\" FROM PUBLIC");
      statement.execute("REVOKE ALL ON SCHEMA public FROM PUBLIC");
      statement.execute("CREATE SCHEMA " + METADATA_SCHEMA);
      statement.execute("REVOKE ALL ON SCHEMA " + METADATA_SCHEMA + " FROM PUBLIC");
      statement.execute("CREATE TABLE " + METADATA_SCHEMA + ".identity ("
          + "run_id uuid PRIMARY KEY, database_name text NOT NULL, "
          + "system_identifier text NOT NULL)");
    }
    try (var insert = admin.prepareStatement("INSERT INTO " + METADATA_SCHEMA
        + ".identity (run_id,database_name,system_identifier) VALUES (?::uuid,?,?)")) {
      insert.setString(1, ownership.runId().toString());
      insert.setString(2, ownership.database());
      insert.setString(3, ownership.systemIdentifier());
      insert.executeUpdate();
    }
    BootstrapRoleInventory.create(admin, ownership, passwords);
    BootstrapSchemaInventory.create(admin);
  }

  static void verifyExisting(Connection admin, RunOwnership ownership,
      EnumMap<Principal, char[]> passwords) throws SQLException {
    verifyMetadataTable(admin);
    verifyPublicSchemaEmpty(admin);
    try (var statement = admin.createStatement();
        var rows = statement.executeQuery("SELECT run_id::text, database_name, "
            + "system_identifier FROM " + METADATA_SCHEMA + ".identity")) {
      final boolean matches = rows.next()
          && ownership.runId().toString().equals(rows.getString(1))
          && ownership.database().equals(rows.getString(2))
          && ownership.systemIdentifier().equals(rows.getString(3))
          && !rows.next();
      if (!matches) {
        throw new IllegalStateException("Bootstrap ownership mismatch");
      }
    }
    BootstrapRoleInventory.verify(admin, ownership, passwords);
    BootstrapSchemaInventory.verify(admin);
  }

  /**
   * Rejects public-schema objects on fresh bootstrap and on owned reentry.
   *
   * <p>The class, routine, and type catalogs do not cover every namespace object.
   * Namespace dependencies also detect objects such as collations without
   * evaluating potentially untrusted user-defined SQL.
   */
  private static void verifyPublicSchemaEmpty(Connection admin) throws SQLException {
    final String sql = "SELECT "
        + "(SELECT count(*) FROM pg_class WHERE relnamespace='public'::regnamespace) + "
        + "(SELECT count(*) FROM pg_proc WHERE pronamespace='public'::regnamespace) + "
        + "(SELECT count(*) FROM pg_type WHERE typnamespace='public'::regnamespace) + "
        + "(SELECT count(*) FROM pg_depend WHERE refclassid='pg_namespace'::regclass "
        + "AND refobjid='public'::regnamespace AND refobjsubid=0)";
    if (BootstrapSql.count(admin, sql) != 0) {
      throw new IllegalStateException("Unexpected public schema object");
    }
  }

  private static void verifyMetadataTable(Connection admin) throws SQLException {
    final String sql = "SELECT EXISTS(SELECT 1 FROM pg_class c "
        + "JOIN pg_namespace n ON n.oid=c.relnamespace "
        + "WHERE n.nspname='simplematch_bootstrap' AND c.relname='identity' "
        + "AND c.relkind='r' AND c.relowner="
        + "(SELECT oid FROM pg_roles WHERE rolname=current_user) "
        + "AND NOT EXISTS(SELECT 1 FROM aclexplode(c.relacl) a "
        + "WHERE a.grantee<>c.relowner))";
    if (!BootstrapSql.exists(admin, sql)) {
      throw new IllegalStateException("Bootstrap metadata table owner or ACL mismatch");
    }
    verifyMetadataColumns(admin);
    verifyMetadataPrimaryKey(admin);
    verifyMetadataObjects(admin);
  }

  private static void verifyMetadataColumns(Connection admin) throws SQLException {
    final String query = "SELECT attname, atttypid::regtype::text, attnotnull "
        + "FROM pg_attribute WHERE attrelid='simplematch_bootstrap.identity'::regclass "
        + "AND attnum>0 AND NOT attisdropped ORDER BY attnum";
    final String[] names = {"run_id", "database_name", "system_identifier"};
    final String[] types = {"uuid", "text", "text"};
    try (var statement = admin.createStatement(); var rows = statement.executeQuery(query)) {
      for (int index = 0; index < names.length; index++) {
        if (!rows.next() || !names[index].equals(rows.getString(1))
            || !types[index].equals(rows.getString(2)) || !rows.getBoolean(3)) {
          throw new IllegalStateException("Bootstrap metadata column mismatch");
        }
      }
      if (rows.next()) {
        throw new IllegalStateException("Unexpected bootstrap metadata column");
      }
    }
  }

  private static void verifyMetadataPrimaryKey(Connection admin) throws SQLException {
    final String sql = "SELECT count(*) FROM pg_constraint c "
        + "JOIN pg_attribute a ON a.attrelid=c.conrelid AND a.attname='run_id' "
        + "WHERE c.conrelid='simplematch_bootstrap.identity'::regclass "
        + "AND c.contype='p' AND c.conname='identity_pkey' "
        + "AND c.conkey=ARRAY[a.attnum]::smallint[] AND NOT c.condeferrable";
    if (BootstrapSql.count(admin, sql) != 1) {
      throw new IllegalStateException("Bootstrap metadata primary key mismatch");
    }
  }

  private static void verifyMetadataObjects(Connection admin) throws SQLException {
    if (BootstrapSql.count(admin,
        "SELECT count(*) FROM pg_class WHERE relnamespace="
            + "'simplematch_bootstrap'::regnamespace AND "
            + "(relname, relkind) NOT IN (('identity', 'r'), ('identity_pkey', 'i'))") != 0
        || BootstrapSql.count(admin,
            "SELECT count(*) FROM pg_proc WHERE pronamespace="
                + "'simplematch_bootstrap'::regnamespace") != 0
        || BootstrapSql.count(admin,
            "SELECT count(*) FROM pg_type WHERE typnamespace="
                + "'simplematch_bootstrap'::regnamespace "
                + "AND typname NOT IN ('identity', '_identity')") != 0
        // Collations and other schema-dependent objects have no pg_class/pg_type inventory.
        || BootstrapSql.count(admin,
            "SELECT count(*) FROM pg_depend WHERE "
                + "refclassid='pg_namespace'::regclass "
                + "AND refobjid='simplematch_bootstrap'::regnamespace "
                + "AND refobjsubid=0 "
                + "AND classid NOT IN ('pg_class'::regclass, 'pg_type'::regclass)") != 0) {
      throw new IllegalStateException("Unexpected bootstrap metadata object");
    }
  }
}
