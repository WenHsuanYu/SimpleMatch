package com.simplematch.tools.postgresql;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.simplematch.tools.postgresql.PostgresBootstrap.Principal;
import com.simplematch.tools.postgresql.PostgresBootstrap.RunOwnership;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Verifies the public owner-migrate-authorize seam with real restricted PostgreSQL logins. */
class PostgresMigrationIntegrationTest {
  @Test
  void migratorOwnsFlywayHistoryAndRuntimeGetsOnlyDeclaredObjectPrivileges() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin();
        var runtime = fixture.login(Principal.RISK_RUNTIME)) {
      try (var migrator = fixture.login(Principal.RISK_MIGRATOR)) {
        for (var connection : List.of(migrator, runtime)) {
          try (var sql = connection.createStatement();
              var rows =
                  sql.executeQuery("SELECT system_identifier::text FROM pg_control_system()")) {
            assertTrue(rows.next());
            assertEquals(fixture.systemIdentifier, rows.getString(1));
          }
        }
      }
      final var policy = new PostgresMigration.Policy(
          List.of(new PostgresMigration.TableGrant("sample_event", Set.of(
              PostgresMigration.TablePrivilege.SELECT, PostgresMigration.TablePrivilege.INSERT))),
          List.of(new PostgresMigration.SequenceGrant("sample_sequence", Set.of(
              PostgresMigration.SequencePrivilege.USAGE))),
          List.of(new PostgresMigration.FunctionGrant("sample_marker()")));
      final var first = PostgresMigration.install(admin, fixture.ownership(),
          fixture.migrator(Principal.RISK_MIGRATOR), runtime,
          PostgresMigration.Owner.RISK, "classpath:pg275/risk", policy);
      assertEquals(1, first);

      try (var sql = runtime.createStatement()) {
        assertEquals(1, sql.executeUpdate("INSERT INTO risk_service.sample_event VALUES (7,'ok')"));
        try (var rows =
            sql.executeQuery("SELECT payload FROM risk_service.sample_event WHERE id=7")) {
          assertTrue(rows.next());
          assertEquals("ok", rows.getString(1));
        }
        try (var rows = sql.executeQuery("SELECT risk_service.sample_marker()")) {
          assertTrue(rows.next());
          assertEquals(7, rows.getInt(1));
        }
        try (var rows = sql.executeQuery("SELECT nextval('risk_service.sample_sequence')")) {
          assertTrue(rows.next());
          assertEquals(1L, rows.getLong(1));
        }
        assertEquals(
            "42501",
            assertThrows(
                    SQLException.class,
                    () ->
                        sql.executeUpdate(
                            "UPDATE risk_service.sample_event SET payload='bad' WHERE id=7"))
                .getSQLState());
        assertEquals("42501", assertThrows(SQLException.class,
            () -> sql.executeUpdate("DELETE FROM risk_service.sample_event WHERE id=7"))
            .getSQLState());
        assertEquals("42501", assertThrows(SQLException.class,
            () -> sql.execute("TRUNCATE risk_service.sample_event"))
            .getSQLState());
        assertEquals("42501", assertThrows(SQLException.class,
            () -> sql.execute("SELECT setval('risk_service.sample_sequence',99)"))
            .getSQLState());
        assertEquals("42501", assertThrows(SQLException.class,
            () -> sql.execute("CREATE TABLE risk_service.rogue(id integer)"))
            .getSQLState());
        assertEquals("42501", assertThrows(SQLException.class,
            () -> sql.execute("SELECT * FROM risk_service.flyway_schema_history"))
            .getSQLState());
        assertEquals("42501", assertThrows(SQLException.class,
            () -> sql.execute("SELECT * FROM account_service.account_limits"))
            .getSQLState());
      }
      assertEquals(0, PostgresMigration.install(admin, fixture.ownership(),
          fixture.migrator(Principal.RISK_MIGRATOR), runtime,
          PostgresMigration.Owner.RISK, "classpath:pg275/risk", policy));
      try (var owner = fixture.login(Principal.RISK_MIGRATOR);
          var sql = owner.createStatement();
          var rows = sql.executeQuery("SELECT COUNT(*) FROM risk_service.flyway_schema_history")) {
        assertTrue(rows.next());
        assertEquals(1, rows.getInt(1));
      }
      assertFalse(runtime.getMetaData().isReadOnly());
    }
  }

  @Test
  void previouslyBootstrappedOwnerMigratesWithoutAdministratorCredentials() throws Exception {
    try (var fixture = new Fixture(); var runtime = fixture.login(Principal.RISK_RUNTIME)) {
      final var wrongRun = new RunOwnership(fixture.otherRunId,
          "simplematch_run_" + fixture.otherRunId.toString().replace("-", ""),
          fixture.systemIdentifier);
      assertThrows(IllegalStateException.class, () -> PostgresMigration.installAfterBootstrap(
          wrongRun, fixture.migrator(Principal.RISK_MIGRATOR), runtime,
          PostgresMigration.Owner.RISK, "classpath:pg275/risk", fixture.riskPolicy()));

      assertEquals(1, PostgresMigration.installAfterBootstrap(fixture.ownership(),
          fixture.migrator(Principal.RISK_MIGRATOR), runtime,
          PostgresMigration.Owner.RISK, "classpath:pg275/risk", fixture.riskPolicy()));
      assertEquals(0, PostgresMigration.installAfterBootstrap(fixture.ownership(),
          fixture.migrator(Principal.RISK_MIGRATOR), runtime,
          PostgresMigration.Owner.RISK, "classpath:pg275/risk", fixture.riskPolicy()));
      try (var sql = runtime.createStatement()) {
        assertEquals("42501", assertThrows(SQLException.class,
            () -> sql.executeUpdate("CREATE TABLE risk_service.unowned_probe(id bigint)"))
            .getSQLState());
      }
    }
  }

  @Test
  void preprovisionedOutboxCdcSelectPreservesMigratorRerunOnlyForExactPublication()
      throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin();
        var runtime = fixture.login(Principal.RISK_RUNTIME)) {
      assertEquals(1, fixture.installRisk(admin, runtime));
      try (var riskMigrator = fixture.login(Principal.RISK_MIGRATOR);
          var statement = riskMigrator.createStatement()) {
        statement.execute("CREATE TABLE risk_service.outbox (id bigint PRIMARY KEY)");
      }
      try (var accountMigrator = fixture.login(Principal.ACCOUNT_MIGRATOR);
          var statement = accountMigrator.createStatement()) {
        statement.execute("CREATE TABLE account_service.outbox (id bigint PRIMARY KEY)");
      }
      try (var statement = admin.createStatement()) {
        statement.execute("GRANT SELECT ON TABLE risk_service.outbox TO risk_service_cdc");
      }
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime),
          "An unsanctioned prepublication CDC grant must remain drift");
      try (var statement = admin.createStatement()) {
        statement.execute("REVOKE SELECT ON TABLE risk_service.outbox FROM risk_service_cdc");
      }
      PostgresPublications.provision(admin, fixture.ownership());
      assertEquals(0, fixture.installRisk(admin, runtime),
          "A correctly published CDC SELECT must not invalidate an idempotent T02 migration");
      try (var statement = admin.createStatement()) {
        statement.execute("GRANT UPDATE ON TABLE risk_service.outbox TO risk_service_cdc");
      }
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime),
          "CDC UPDATE must remain forbidden after publication");
      try (var statement = admin.createStatement()) {
        statement.execute("REVOKE UPDATE ON TABLE risk_service.outbox FROM risk_service_cdc");
        statement.execute("GRANT SELECT ON TABLE risk_service.sample_event TO risk_service_cdc");
      }
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime),
          "Other Risk tables must never inherit the outbox CDC exception");
      try (var statement = admin.createStatement()) {
        statement.execute("REVOKE SELECT ON TABLE risk_service.sample_event FROM risk_service_cdc");
        statement.execute("ALTER PUBLICATION dbz_risk_service_outbox "
            + "SET TABLE risk_service.outbox WHERE (id > 0)");
      }
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime),
          "Filtered publications do not authorize the CDC exception");
      try (var statement = admin.createStatement()) {
        statement.execute("ALTER PUBLICATION dbz_risk_service_outbox "
            + "SET TABLE risk_service.outbox (id)");
      }
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime),
          "Column-limited publications do not authorize the CDC exception");
      try (var statement = admin.createStatement()) {
        statement.execute("ALTER PUBLICATION dbz_risk_service_outbox "
            + "SET TABLE risk_service.outbox");
        statement.execute("CREATE TABLE risk_service.unpublished_probe (id bigint PRIMARY KEY)");
        statement.execute("ALTER PUBLICATION dbz_risk_service_outbox "
            + "ADD TABLE risk_service.unpublished_probe");
      }
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime),
          "Extra published tables must not authorize the CDC exception");
      try (var statement = admin.createStatement()) {
        statement.execute("ALTER PUBLICATION dbz_risk_service_outbox "
            + "DROP TABLE risk_service.unpublished_probe");
        statement.execute("DROP TABLE risk_service.unpublished_probe");
      }
      assertEquals(0, fixture.installRisk(admin, runtime));
      try (var statement = admin.createStatement()) {
        statement.execute("GRANT CREATE ON DATABASE \"" + fixture.database
            + "\" TO risk_service_migrator");
        statement.execute("ALTER PUBLICATION dbz_risk_service_outbox "
            + "OWNER TO risk_service_migrator");
        statement.execute("REVOKE CREATE ON DATABASE \"" + fixture.database
            + "\" FROM risk_service_migrator");
      }
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime),
          "Publication ownership drift must not authorize the CDC exception");
      try (var statement = admin.createStatement()) {
        statement.execute("DROP PUBLICATION dbz_risk_service_outbox");
      }
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime),
          "CDC SELECT must become drift when the approved publication disappears");
    }
  }

  @Test
  void identityInsertDoesNotRequireDirectIdentitySequencePrivileges() throws Exception {
    try (var fixture = new Fixture();
        var admin = fixture.admin();
        var runtime = fixture.login(Principal.RISK_RUNTIME)) {
      assertEquals(1, fixture.installRisk(admin, runtime));
      try (var sql = runtime.createStatement()) {
        try (var rows =
            sql.executeQuery(
                "INSERT INTO risk_service.sample_identity (payload) "
                    + "VALUES ('identity') RETURNING id")) {
          assertTrue(rows.next());
          assertEquals(1L, rows.getLong(1));
        }
        assertEquals(
            "42501",
            assertThrows(
                    SQLException.class,
                    () -> {
                      try (var ignored =
                          sql.executeQuery(
                              "SELECT nextval('risk_service.sample_identity_id_seq')")) {
                        fail("runtime must not access the identity sequence");
                      }
                    })
                .getSQLState());
        assertEquals(
            "42501",
            assertThrows(
                    SQLException.class,
                    () ->
                        sql.execute(
                            "UPDATE risk_service.sample_identity "
                                + "SET payload='forbidden' WHERE id=1"))
                .getSQLState());
        assertEquals(
            "42501",
            assertThrows(
                    SQLException.class,
                    () -> sql.execute("DELETE FROM risk_service.sample_identity WHERE id=1"))
                .getSQLState());
      }
      assertEquals(0, fixture.installRisk(admin, runtime));
    }
  }

  @Test
  void runtimeSearchPathCannotExpandPrivilegesOrInvalidateOwnerReentry() throws Exception {
    try (var fixture = new Fixture();
        var admin = fixture.admin();
        var accountRuntime = fixture.login(Principal.ACCOUNT_RUNTIME);
        var adminSql = admin.createStatement()) {
      final var accountPolicy =
          new PostgresMigration.Policy(
              List.of(
                  new PostgresMigration.TableGrant(
                      "owner_fixture",
                      Set.of(
                          PostgresMigration.TablePrivilege.SELECT,
                          PostgresMigration.TablePrivilege.INSERT))),
              List.of(),
              List.of());
      assertEquals(
          1,
          PostgresMigration.install(
              admin,
              fixture.ownership(),
              fixture.migrator(Principal.ACCOUNT_MIGRATOR),
              accountRuntime,
              PostgresMigration.Owner.ACCOUNT,
              "classpath:pg275/account",
              accountPolicy));
      adminSql.execute(
          "ALTER ROLE risk_service_runtime IN DATABASE "
              + fixture.database
              + " SET search_path = account_service, public");

      try (var runtime = fixture.login(Principal.RISK_RUNTIME);
          var runtimeSql = runtime.createStatement()) {
        try (var rows = runtimeSql.executeQuery("SHOW search_path")) {
          assertTrue(rows.next());
          assertEquals("account_service, public", rows.getString(1));
        }
        assertEquals(1, fixture.installRisk(admin, runtime));
        assertEquals(
            "42P01",
            assertThrows(
                    SQLException.class,
                    () -> {
                      try (var ignored = runtimeSql.executeQuery("SELECT * FROM sample_event")) {
                        fail("runtime must not resolve an unqualified relation");
                      }
                    })
                .getSQLState());
        assertEquals(
            "42501",
            assertThrows(
                    SQLException.class,
                    () -> {
                      try (var ignored =
                          runtimeSql.executeQuery("SELECT * FROM account_service.owner_fixture")) {
                        fail("runtime must not select another owner's table");
                      }
                    })
                .getSQLState());
        assertEquals(
            1,
            runtimeSql.executeUpdate(
                "INSERT INTO risk_service.sample_event VALUES (51,'qualified')"));
        assertEquals(
            "42501",
            assertThrows(
                    SQLException.class,
                    () ->
                        runtimeSql.executeUpdate(
                            "UPDATE risk_service.sample_event "
                                + "SET payload='denied' WHERE id=51"))
                .getSQLState());

        runtimeSql.execute("SET search_path TO account_service, risk_service, public");
        try (var rows = runtimeSql.executeQuery("SHOW search_path")) {
          assertTrue(rows.next());
          assertEquals("account_service, risk_service, public", rows.getString(1));
        }
        assertEquals(1, runtimeSql.executeUpdate(
            "INSERT INTO sample_event VALUES (52,'unqualified')"));
        assertEquals("42501", assertThrows(SQLException.class,
            () -> runtimeSql.execute("CREATE TABLE account_service.unauthorized_275 (id integer)"))
            .getSQLState());
        assertEquals("42501", assertThrows(SQLException.class,
            () -> runtimeSql.execute("SET ROLE risk_service_migrator")).getSQLState());
        try (var rows = runtimeSql.executeQuery("SELECT count(*) FROM risk_service.sample_event")) {
          assertTrue(rows.next());
          assertEquals(2L, rows.getLong(1));
        }
        assertEquals(0, fixture.installRisk(admin, runtime));
      }
    }
  }

  @Test
  void everyRetainedOwnerInstallsIndependentVersionOneHistoryAndCannotReadItsPeers()
      throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin()) {
      final var policy = new PostgresMigration.Policy(
          List.of(new PostgresMigration.TableGrant("owner_fixture", Set.of(
              PostgresMigration.TablePrivilege.SELECT, PostgresMigration.TablePrivilege.INSERT))),
          List.of(), List.of());
      try (var riskRuntime = fixture.login(Principal.RISK_RUNTIME)) {
        assertEquals(1, fixture.installRisk(admin, riskRuntime));
        assertEquals(0, fixture.installRisk(admin, riskRuntime));
      }
      for (var owner : PostgresMigration.Owner.values()) {
        if (owner == PostgresMigration.Owner.RISK) {
          continue;
        }
        final String location =
            "classpath:pg275/" + owner.name().toLowerCase(java.util.Locale.ROOT);
        try (var runtime = fixture.loginRole(owner.runtimeRole())) {
          assertEquals(1, PostgresMigration.install(admin, fixture.ownership(),
              fixture.migratorRole(owner.migratorRole()), runtime, owner, location, policy));
          assertEquals(0, PostgresMigration.install(admin, fixture.ownership(),
              fixture.migratorRole(owner.migratorRole()), runtime, owner, location, policy));
          try (var sql = runtime.createStatement()) {
            assertEquals(1, sql.executeUpdate("INSERT INTO " + owner.schema()
                + ".owner_fixture VALUES (8,'owned')"));
            try (var rows = sql.executeQuery("SELECT payload FROM " + owner.schema()
                + ".owner_fixture WHERE id=8")) {
              assertTrue(rows.next());
              assertEquals("owned", rows.getString(1));
            }
            assertEquals("42501", assertThrows(SQLException.class,
                () -> sql.execute("SELECT * FROM " + owner.schema()
                    + ".flyway_schema_history")).getSQLState());
            assertEquals("42501", assertThrows(SQLException.class,
                () -> sql.execute("SET ROLE " + owner.migratorRole())).getSQLState());
            assertEquals("42501", assertThrows(SQLException.class,
                () -> sql.execute("UPDATE " + owner.schema()
                    + ".owner_fixture SET payload='denied' WHERE id=8")).getSQLState());
            assertEquals("42501", assertThrows(SQLException.class,
                () -> sql.execute("DELETE FROM " + owner.schema()
                    + ".owner_fixture WHERE id=8")).getSQLState());
            assertEquals("42501", assertThrows(SQLException.class,
                () -> sql.execute("TRUNCATE " + owner.schema()
                    + ".owner_fixture")).getSQLState());
            assertEquals("42501", assertThrows(SQLException.class,
                () -> sql.execute("CREATE TABLE " + owner.schema()
                    + ".unauthorized (id integer)")).getSQLState());
          }
        }
      }
      for (var owner : PostgresMigration.Owner.values()) {
        try (var sql = admin.prepareStatement("SELECT count(*) FROM " + owner.schema()
            + ".flyway_schema_history WHERE version='1' AND success")) {
          try (var rows = sql.executeQuery()) {
            assertTrue(rows.next());
            assertEquals(1, rows.getLong(1));
          }
        }
      }
      try (var account = fixture.loginRole(PostgresMigration.Owner.ACCOUNT.runtimeRole());
          var sql = account.createStatement()) {
        assertEquals("42501", assertThrows(SQLException.class, () -> sql.execute(
            "SELECT * FROM persistence.owner_fixture")).getSQLState());
      }
    }
  }

  @Test
  void unexpectedFirstInstallHistoryOrSchemaOwnerFailsClosed() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin();
        var runtime = fixture.login(Principal.RISK_RUNTIME);
        var sql = admin.createStatement()) {
      sql.execute("CREATE TABLE risk_service.flyway_schema_history (installed_rank integer)");
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime));
      sql.execute("DROP TABLE risk_service.flyway_schema_history");
      sql.execute("ALTER SCHEMA risk_service OWNER TO account_service_migrator");
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime));
      try (var rows = sql.executeQuery("SELECT to_regclass('risk_service.sample_event')")) {
        assertTrue(rows.next());
        assertNull(rows.getObject(1));
      }
    }
  }

  @Test
  void preexistingStandaloneTypeCannotBypassEmptySchemaGate() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin();
        var runtime = fixture.login(Principal.RISK_RUNTIME);
        var migrator = fixture.login(Principal.RISK_MIGRATOR);
        var sql = admin.createStatement()) {
      sql.execute("CREATE TYPE risk_service.preexisting_state AS ENUM ('active')");
      assertThrows(IllegalStateException.class,
          () -> MigrationSchemaGuard.requireEmptySchema(migrator, "risk_service"));
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime));
      try (var rows = sql.executeQuery("SELECT to_regclass('risk_service.sample_event')")) {
        assertTrue(rows.next());
        assertNull(rows.getObject(1));
      }
    }
  }

  @Test
  void preexistingCollationCannotBypassEmptySchemaGate() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin();
        var migrator = fixture.login(Principal.RISK_MIGRATOR);
        var sql = admin.createStatement()) {
      sql.execute("CREATE COLLATION risk_service.preexisting_collation "
          + "FROM pg_catalog.\"C\"");
      assertThrows(IllegalStateException.class,
          () -> MigrationSchemaGuard.requireEmptySchema(migrator, "risk_service"));
    }
  }

  @Test
  void wrongMigratorOrRuntimeOrRunIdentityCannotBeginInstallation() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin();
        var riskRuntime = fixture.login(Principal.RISK_RUNTIME);
        var accountRuntime = fixture.login(Principal.ACCOUNT_RUNTIME)) {
      assertThrows(IllegalStateException.class, () -> PostgresMigration.install(admin,
          fixture.ownership(), fixture.migrator(Principal.ACCOUNT_MIGRATOR), riskRuntime,
          PostgresMigration.Owner.RISK, "classpath:pg275/risk", fixture.riskPolicy()));
      assertThrows(IllegalStateException.class, () -> PostgresMigration.install(admin,
          fixture.ownership(), fixture.migrator(Principal.RISK_MIGRATOR), accountRuntime,
          PostgresMigration.Owner.RISK, "classpath:pg275/risk", fixture.riskPolicy()));
      assertThrows(IllegalStateException.class, () -> PostgresMigration.install(admin,
          new RunOwnership(fixture.otherRunId, "simplematch_run_"
              + fixture.otherRunId.toString().replace("-", ""), fixture.systemIdentifier),
          fixture.migrator(Principal.RISK_MIGRATOR), riskRuntime,
          PostgresMigration.Owner.RISK, "classpath:pg275/risk", fixture.riskPolicy()));
    }
  }

  @Test
  void runtimeOnAnotherDatabaseCannotCauseAnOwnerMigration() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin();
        var adminSql = admin.createStatement()) {
      adminSql.execute("CREATE DATABASE decoy_275");
      try (var decoyAdmin = fixture.adminInDatabase("decoy_275");
          var decoySql = decoyAdmin.createStatement()) {
        decoySql.execute("CREATE SCHEMA risk_service AUTHORIZATION risk_service_migrator");
        decoySql.execute("GRANT USAGE ON SCHEMA risk_service TO risk_service_runtime");
      }
      try (var decoyRuntime = fixture.loginInDatabase("decoy_275", Principal.RISK_RUNTIME)) {
        assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, decoyRuntime));
      }
      try (var rows = adminSql.executeQuery("SELECT to_regclass('risk_service.sample_event')")) {
        assertTrue(rows.next());
        assertNull(rows.getObject(1));
      }
    }
  }

  @Test
  void anotherClusterWithSameDatabaseAndRolesCannotRunFlyway() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin();
        var runtime = fixture.login(Principal.RISK_RUNTIME);
        var foreign = new PostgreSQLContainer("postgres:18.4")
            .withDatabaseName(fixture.database)) {
      foreign.withLabel("simplematch.issue", "275");
      foreign.withLabel("simplematch.run", UUID.randomUUID().toString());
      foreign.withCommand("postgres", "-c", "cluster_name=" + fixture.database);
      foreign.withStartupTimeout(Duration.ofSeconds(90));
      foreign.start();
      try (var otherAdmin = DriverManager.getConnection(foreign.getJdbcUrl(),
          foreign.getUsername(), foreign.getPassword())) {
        final String otherSystemIdentifier;
        try (var sql = otherAdmin.createStatement();
            var rows =
                sql.executeQuery("SELECT system_identifier::text FROM pg_control_system()")) {
          assertTrue(rows.next());
          otherSystemIdentifier = rows.getString(1);
        }
        assertNotEquals(fixture.systemIdentifier, otherSystemIdentifier);
        PostgresBootstrap.provision(otherAdmin,
            new RunOwnership(fixture.runId, fixture.database, otherSystemIdentifier),
            principal -> fixture.passwords.get(principal).clone());

        final var foreignMigrator = new PGSimpleDataSource();
        foreignMigrator.setUrl(foreign.getJdbcUrl());
        foreignMigrator.setUser(Principal.RISK_MIGRATOR.role());
        foreignMigrator.setPassword(new String(fixture.passwords.get(Principal.RISK_MIGRATOR)));
        assertThrows(IllegalStateException.class, () -> PostgresMigration.install(admin,
            fixture.ownership(), foreignMigrator, runtime, PostgresMigration.Owner.RISK,
            "classpath:pg275/risk", fixture.riskPolicy()));
        try (var foreignRuntime = DriverManager.getConnection(foreign.getJdbcUrl(),
            Principal.RISK_RUNTIME.role(),
            new String(fixture.passwords.get(Principal.RISK_RUNTIME)))) {
          assertThrows(IllegalStateException.class, () -> PostgresMigration.install(admin,
              fixture.ownership(), fixture.migrator(Principal.RISK_MIGRATOR), foreignRuntime,
              PostgresMigration.Owner.RISK, "classpath:pg275/risk", fixture.riskPolicy()));
        }
        final var changingProvider = new PGSimpleDataSource() {
          private int connections;

          @Override
          public Connection getConnection() throws SQLException {
            return ++connections == 1 ? fixture.login(Principal.RISK_MIGRATOR)
                : foreignMigrator.getConnection();
          }
        };
        assertThrows(IllegalStateException.class, () -> PostgresMigration.install(admin,
            fixture.ownership(), changingProvider, runtime, PostgresMigration.Owner.RISK,
            "classpath:pg275/risk", fixture.riskPolicy()));
        try (var sql = otherAdmin.createStatement();
            var rows = sql.executeQuery("SELECT to_regclass('risk_service.sample_event')")) {
          assertTrue(rows.next());
          assertNull(rows.getObject(1));
        }
        try (var sql = admin.createStatement();
            var rows = sql.executeQuery("SELECT to_regclass('risk_service.sample_event')")) {
          assertTrue(rows.next());
          assertNull(rows.getObject(1));
        }
      }
    }
  }

  @Test
  void publicTableAndFunctionGrantsCauseRerunToFailClosed() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin();
        var runtime = fixture.login(Principal.RISK_RUNTIME); var sql = admin.createStatement()) {
      assertEquals(1, fixture.installRisk(admin, runtime));
      sql.execute("GRANT SELECT ON risk_service.sample_event TO PUBLIC");
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime));
      sql.execute("REVOKE SELECT ON risk_service.sample_event FROM PUBLIC");
      sql.execute("GRANT EXECUTE ON FUNCTION risk_service.sample_marker() TO PUBLIC");
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime));
      sql.execute("REVOKE EXECUTE ON FUNCTION risk_service.sample_marker() FROM PUBLIC");
      sql.execute("GRANT INSERT ON risk_service.sample_event TO risk_service_runtime "
          + "WITH GRANT OPTION");
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime));
    }
  }

  @Test
  void unlistedObjectsAndExcessiveRelationOrSequenceGrantsFailClosed() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin();
        var runtime = fixture.login(Principal.RISK_RUNTIME);
        var migrator = fixture.login(Principal.RISK_MIGRATOR);
        var sql = admin.createStatement(); var ownerSql = migrator.createStatement()) {
      assertEquals(1, fixture.installRisk(admin, runtime));
      sql.execute("GRANT REFERENCES ON risk_service.sample_event TO risk_service_runtime");
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime));
      sql.execute("REVOKE REFERENCES ON risk_service.sample_event FROM risk_service_runtime");
      sql.execute("GRANT TRIGGER ON risk_service.sample_event TO risk_service_runtime");
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime));
      sql.execute("REVOKE TRIGGER ON risk_service.sample_event FROM risk_service_runtime");
      sql.execute("GRANT USAGE ON SEQUENCE risk_service.sample_identity_id_seq "
          + "TO risk_service_runtime");
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime));
      sql.execute("REVOKE USAGE ON SEQUENCE risk_service.sample_identity_id_seq "
          + "FROM risk_service_runtime");

      ownerSql.execute("CREATE TABLE risk_service.unlisted_event (id bigint PRIMARY KEY)");
      sql.execute("GRANT SELECT ON risk_service.unlisted_event TO risk_service_runtime");
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime));
      sql.execute("REVOKE SELECT ON risk_service.unlisted_event FROM risk_service_runtime");
      ownerSql.execute("CREATE FUNCTION risk_service.unlisted_marker() RETURNS integer "
          + "LANGUAGE SQL AS $$ SELECT 11 $$");
      sql.execute("GRANT EXECUTE ON FUNCTION risk_service.unlisted_marker() "
          + "TO risk_service_runtime");
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime));
      sql.execute("REVOKE EXECUTE ON FUNCTION risk_service.unlisted_marker() "
          + "FROM risk_service_runtime");
      assertEquals(0, fixture.installRisk(admin, runtime));
    }
  }

  @Test
  void columnLevelDmlGrantCannotBypassTablePolicy() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin();
        var runtime = fixture.login(Principal.RISK_RUNTIME);
        var adminSql = admin.createStatement(); var runtimeSql = runtime.createStatement()) {
      assertEquals(1, fixture.installRisk(admin, runtime));
      assertEquals(1, runtimeSql.executeUpdate(
          "INSERT INTO risk_service.sample_event VALUES (17,'before')"));
      adminSql.execute("GRANT UPDATE(payload) ON risk_service.sample_event "
          + "TO risk_service_runtime");
      try (var rows =
          runtimeSql.executeQuery(
              "SELECT "
                  + "has_table_privilege(current_user, 'risk_service.sample_event', 'UPDATE'), "
                  + "has_column_privilege(current_user, 'risk_service.sample_event', "
                  + "'payload', 'UPDATE')")) {
        assertTrue(rows.next());
        assertFalse(rows.getBoolean(1));
        assertTrue(rows.getBoolean(2));
      }
      assertEquals(1, runtimeSql.executeUpdate(
          "UPDATE risk_service.sample_event SET payload='after' WHERE id=17"));
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime));
    }
  }

  @Test
  void migrationThatGrantsPublicSchemaUsageFailsDuringFirstInstallation() throws Exception {
    try (var fixture = new Fixture();
        var admin = fixture.admin();
        var runtime = fixture.login(Principal.RISK_RUNTIME)) {
      final var failure =
          assertThrows(
              IllegalStateException.class,
              () ->
                  PostgresMigration.install(
                      admin,
                      fixture.ownership(),
                      fixture.migrator(Principal.RISK_MIGRATOR),
                      runtime,
                      PostgresMigration.Owner.RISK,
                      "classpath:pg275/unsafe-schema",
                      new PostgresMigration.Policy(List.of(), List.of(), List.of())));
      assertEquals("Unexpected PostgreSQL service schema grant", failure.getMessage());
    }
  }

  @Test
  void migrationRevokingRuntimeSchemaUsageCannotPassFirstInstall() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin();
        var runtime = fixture.login(Principal.RISK_RUNTIME);
        var sql = admin.createStatement(); var runtimeSql = runtime.createStatement()) {
      final var policy =
          new PostgresMigration.Policy(
              List.of(
                  new PostgresMigration.TableGrant(
                      "sample_event",
                      Set.of(
                          PostgresMigration.TablePrivilege.SELECT,
                          PostgresMigration.TablePrivilege.INSERT))),
              List.of(),
              List.of());
      assertThrows(
          IllegalStateException.class,
          () ->
              PostgresMigration.install(
                  admin,
                  fixture.ownership(),
                  fixture.migrator(Principal.RISK_MIGRATOR),
                  runtime,
                  PostgresMigration.Owner.RISK,
                  "classpath:pg275/unsafe-missing-usage",
                  policy));
      try (var rows =
          sql.executeQuery(
              "SELECT has_schema_privilege("
                  + "'risk_service_runtime', 'risk_service', 'USAGE'), has_table_privilege("
                  + "'risk_service_runtime', 'risk_service.sample_event', 'SELECT')")) {
        assertTrue(rows.next());
        assertFalse(rows.getBoolean(1));
        assertFalse(rows.getBoolean(2));
      }
      assertEquals(
          "42501",
          assertThrows(
                  SQLException.class,
                  () -> {
                    try (var ignored =
                        runtimeSql.executeQuery("SELECT * FROM risk_service.sample_event")) {
                      fail("runtime must not select a table without schema usage");
                    }
                  })
              .getSQLState());
    }
  }

  @Test
  void revokedRuntimeSchemaUsageBlocksExistingInstallationReentry() throws Exception {
    try (var fixture = new Fixture();
        var admin = fixture.admin();
        var runtime = fixture.login(Principal.RISK_RUNTIME);
        var sql = admin.createStatement()) {
      assertEquals(1, fixture.installRisk(admin, runtime));
      sql.execute("REVOKE USAGE ON SCHEMA risk_service FROM risk_service_runtime");
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime));
    }
  }

  @Test
  void securityDefinerFunctionCannotBeAuthorizedDuringFirstInstall() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin();
        var runtime = fixture.login(Principal.RISK_RUNTIME);
        var adminSql = admin.createStatement(); var runtimeSql = runtime.createStatement()) {
      final var policy =
          new PostgresMigration.Policy(
              List.of(),
              List.of(),
              List.of(new PostgresMigration.FunctionGrant("definer_writer()")));
      final var failure =
          assertThrows(
              IllegalStateException.class,
              () ->
                  PostgresMigration.install(
                      admin,
                      fixture.ownership(),
                      fixture.migrator(Principal.RISK_MIGRATOR),
                      runtime,
                      PostgresMigration.Owner.RISK,
                      "classpath:pg275/unsafe-definer",
                      policy));
      assertEquals("SECURITY DEFINER functions require explicit review", failure.getMessage());
      try (var rows =
          adminSql.executeQuery("SELECT payload FROM risk_service.private_event WHERE id=1")) {
        assertTrue(rows.next());
        assertEquals("initial", rows.getString(1));
      }
      assertEquals(
          "42501",
          assertThrows(
                  SQLException.class,
                  () -> {
                    try (var ignored =
                        runtimeSql.executeQuery("SELECT risk_service.definer_writer()")) {
                      fail("runtime must not invoke a security-definer function");
                    }
                  })
              .getSQLState());
      try (var rows =
          adminSql.executeQuery("SELECT payload FROM risk_service.private_event WHERE id=1")) {
        assertTrue(rows.next());
        assertEquals("initial", rows.getString(1));
      }
    }
  }

  @Test
  void securityDefinerFunctionDriftCannotPassExistingInstallationReentry() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin();
        var runtime = fixture.login(Principal.RISK_RUNTIME);
        var adminSql = admin.createStatement(); var runtimeSql = runtime.createStatement()) {
      assertEquals(1, fixture.installRisk(admin, runtime));
      runtimeSql.executeUpdate("INSERT INTO risk_service.sample_event VALUES (47,'original')");
      adminSql.execute("CREATE OR REPLACE FUNCTION risk_service.sample_marker() RETURNS integer "
          + "LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, risk_service "
          + "AS $$ BEGIN UPDATE risk_service.sample_event SET payload='elevated' WHERE id=47; "
          + "RETURN 7; END $$");
      try (var rows = runtimeSql.executeQuery("SELECT risk_service.sample_marker()")) {
        assertTrue(rows.next());
        assertEquals(7, rows.getInt(1));
      }
      try (var rows = runtimeSql.executeQuery(
          "SELECT payload FROM risk_service.sample_event WHERE id=47")) {
        assertTrue(rows.next());
        assertEquals("elevated", rows.getString(1));
      }
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime));
    }
  }

  @Test
  void migrationThatWidensFunctionDefaultsFailsDuringFirstInstallation() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin();
        var runtime = fixture.login(Principal.RISK_RUNTIME)) {
      assertThrows(IllegalStateException.class, () -> PostgresMigration.install(admin,
          fixture.ownership(), fixture.migrator(Principal.RISK_MIGRATOR), runtime,
          PostgresMigration.Owner.RISK, "classpath:pg275/unsafe-defaults",
          new PostgresMigration.Policy(List.of(), List.of(), List.of())));
    }
  }

  @Test
  void missingGrantedPrivilegeAndChangedFlywayChecksumNeverAutoRepair() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin();
        var runtime = fixture.login(Principal.RISK_RUNTIME);
        var sql = admin.createStatement()) {
      assertEquals(1, fixture.installRisk(admin, runtime));
      sql.execute("REVOKE INSERT ON risk_service.sample_event FROM risk_service_runtime");
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime));
      sql.execute("GRANT INSERT ON risk_service.sample_event TO risk_service_runtime");
      assertEquals(0, fixture.installRisk(admin, runtime));
      sql.execute("UPDATE risk_service.flyway_schema_history SET checksum=0 WHERE version='1'");
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime));
      try (var rows = sql.executeQuery("SELECT checksum FROM risk_service.flyway_schema_history "
          + "WHERE version='1'")) {
        assertTrue(rows.next());
        assertEquals(0, rows.getInt(1));
      }
    }
  }

  @Test
  void pendingVersionCannotRunAgainstPreviouslyInstalledOwner() throws Exception {
    try (var installedV1 = getClass().getResourceAsStream(
        "/pg275/risk/V1__create_sample_objects.sql");
        var pendingV1 = getClass().getResourceAsStream(
            "/pg275/pending-version/V1__create_sample_objects.sql")) {
      assertNotNull(installedV1);
      assertNotNull(pendingV1);
      assertArrayEquals(installedV1.readAllBytes(), pendingV1.readAllBytes(),
          "Pending V2 must be tested against identical installed V1 bytes");
    }
    try (var fixture = new Fixture(); var admin = fixture.admin();
        var runtime = fixture.login(Principal.RISK_RUNTIME);
        var sql = admin.createStatement()) {
      assertEquals(1, fixture.installRisk(admin, runtime));
      final var pendingFlyway = Flyway.configure()
          .dataSource(fixture.migrator(Principal.RISK_MIGRATOR))
          .locations("classpath:pg275/pending-version")
          .schemas("risk_service")
          .defaultSchema("risk_service")
          .load();
      final var pending = pendingFlyway.info().pending();
      assertEquals(1, pending.length);
      assertEquals("2", pending[0].getVersion().getVersion());
      final var validation = pendingFlyway.validateWithResult();
      assertFalse(validation.validationSuccessful);
      assertEquals(1, validation.invalidMigrations.size());
      assertEquals(
          "RESOLVED_VERSIONED_MIGRATION_NOT_APPLIED",
          validation.invalidMigrations.getFirst().errorDetails.errorCode.toString());
      final var failure =
          assertThrows(
              IllegalStateException.class,
              () ->
                  PostgresMigration.install(
                      admin,
                      fixture.ownership(),
                      fixture.migrator(Principal.RISK_MIGRATOR),
                      runtime,
                      PostgresMigration.Owner.RISK,
                      "classpath:pg275/pending-version",
                      fixture.riskPolicy()));
      assertEquals("Versioned owner migration rejected", failure.getMessage());
      try (var rows = sql.executeQuery("SELECT to_regclass('risk_service.pending_v2')")) {
        assertTrue(rows.next());
        assertNull(rows.getObject(1));
      }
      try (var rows = sql.executeQuery("SELECT count(*) "
          + "FROM risk_service.flyway_schema_history WHERE success")) {
        assertTrue(rows.next());
        assertEquals(1, rows.getLong(1));
      }
      assertEquals(0, fixture.installRisk(admin, runtime));
    }
  }

  @Test
  void failedPostMigrationGrantLeavesHistoryButCannotAuthorizeOnRetry() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin();
        var runtime = fixture.login(Principal.RISK_RUNTIME)) {
      final var invalidPolicy = new PostgresMigration.Policy(
          List.of(new PostgresMigration.TableGrant("missing_event", Set.of(
              PostgresMigration.TablePrivilege.INSERT))), List.of(), List.of());
      assertThrows(IllegalStateException.class, () -> PostgresMigration.install(admin,
          fixture.ownership(), fixture.migrator(Principal.RISK_MIGRATOR), runtime,
          PostgresMigration.Owner.RISK, "classpath:pg275/risk", invalidPolicy));
      try (var sql = admin.createStatement();
          var rows = sql.executeQuery("SELECT count(*) FROM risk_service.flyway_schema_history "
              + "WHERE version='1' AND success")) {
        assertTrue(rows.next());
        assertEquals(1L, rows.getLong(1));
      }
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime));
      try (var sql = runtime.createStatement()) {
        assertEquals("42501", assertThrows(SQLException.class,
            () -> sql.execute("INSERT INTO risk_service.sample_event VALUES (7,'denied')"))
            .getSQLState());
      }
    }
  }

  @Test
  void partialGrantFailureNeverCommitsWhenRollbackAlsoFails() throws Exception {
    for (var rollbackFails : List.of(false, true)) {
      try (var fixture = new Fixture(); var admin = fixture.admin();
          var runtime = fixture.login(Principal.RISK_RUNTIME);
          var migrator = fixture.login(Principal.RISK_MIGRATOR)) {
        final var invalidPolicy = new PostgresMigration.Policy(
            List.of(new PostgresMigration.TableGrant("missing_event", Set.of(
                PostgresMigration.TablePrivilege.INSERT))), List.of(), List.of());
        assertThrows(IllegalStateException.class, () -> PostgresMigration.install(admin,
            fixture.ownership(), fixture.migrator(Principal.RISK_MIGRATOR), runtime,
            PostgresMigration.Owner.RISK, "classpath:pg275/risk", invalidPolicy));
        final var failureConnection = new FailingGrantConnection(migrator, rollbackFails);
        final var error = assertThrows(SQLException.class, () -> MigrationGrants.authorize(
            failureConnection.proxy(), PostgresMigration.Owner.RISK, fixture.riskPolicy()));
        assertEquals("Injected second GRANT failure", error.getMessage());
        assertEquals(rollbackFails ? 1 : 0, error.getSuppressed().length);
        assertEquals(rollbackFails ? 0 : 1, failureConnection.autoCommitRestores);
        try (var sql = admin.createStatement();
            var rows = sql.executeQuery("SELECT has_table_privilege("
                + "'risk_service_runtime','risk_service.sample_event','INSERT')")) {
          assertTrue(rows.next());
          assertFalse(rows.getBoolean(1));
        }
        if (rollbackFails) {
          migrator.rollback();
        }
      }
    }
  }

  @Test
  void unexpectedDefaultGrantsAndForeignOwnerCredentialsFailClosed() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin();
        var runtime = fixture.login(Principal.RISK_RUNTIME); var sql = admin.createStatement()) {
      sql.execute("ALTER DEFAULT PRIVILEGES FOR ROLE risk_service_migrator "
          + "GRANT EXECUTE ON FUNCTIONS TO PUBLIC");
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime));
      sql.execute("ALTER DEFAULT PRIVILEGES FOR ROLE risk_service_migrator "
          + "REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC");
      sql.execute("ALTER DEFAULT PRIVILEGES FOR ROLE risk_service_migrator "
          + "IN SCHEMA risk_service GRANT SELECT ON TABLES TO PUBLIC");
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime));
    }
  }

  @Test
  void anotherOwnerDefaultFunctionGrantDriftBlocksInstallation() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin();
        var runtime = fixture.login(Principal.RISK_RUNTIME);
        var sql = admin.createStatement()) {
      sql.execute("ALTER DEFAULT PRIVILEGES FOR ROLE account_service_migrator "
          + "GRANT EXECUTE ON FUNCTIONS TO account_service_runtime");
      try (var rows = sql.executeQuery("SELECT count(*) FROM pg_default_acl")) {
        assertTrue(rows.next());
        assertEquals(6L, rows.getLong(1));
      }
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime));
    }
  }

  @Test
  void publicSchemaUsageDriftBlocksValidatedRerun() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin();
        var runtime = fixture.login(Principal.RISK_RUNTIME);
        var sql = admin.createStatement()) {
      assertEquals(1, fixture.installRisk(admin, runtime));
      sql.execute("GRANT USAGE ON SCHEMA risk_service TO PUBLIC");
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime));
    }
  }

  @Test
  void crossOwnerSchemaUsageDriftBlocksRerun() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin();
        var runtime = fixture.login(Principal.RISK_RUNTIME);
        var sql = admin.createStatement()) {
      assertEquals(1, fixture.installRisk(admin, runtime));
      sql.execute("GRANT USAGE ON SCHEMA account_service TO risk_service_runtime");
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime));
    }
  }

  @Test
  void runtimePublicSchemaCreateCannotBypassMigrationPreflight() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin();
        var runtime = fixture.login(Principal.RISK_RUNTIME);
        var adminSql = admin.createStatement(); var runtimeSql = runtime.createStatement()) {
      adminSql.execute("GRANT USAGE, CREATE ON SCHEMA public TO risk_service_runtime");
      runtimeSql.execute("CREATE TABLE public.rogue_275 (id integer)");
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime));
      try (var rows = adminSql.executeQuery("SELECT to_regclass('risk_service.sample_event')")) {
        assertTrue(rows.next());
        assertNull(rows.getObject(1));
      }
    }
  }

  @Test
  void unauthorizedReservedSchemaOrTemporaryRightsFailClosed() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin();
        var runtime = fixture.login(Principal.RISK_RUNTIME);
        var adminSql = admin.createStatement(); var runtimeSql = runtime.createStatement()) {
      adminSql.execute("GRANT USAGE ON SCHEMA simplematch_bootstrap TO account_service_runtime");
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime));
      adminSql.execute("REVOKE USAGE ON SCHEMA simplematch_bootstrap "
          + "FROM account_service_runtime");
      adminSql.execute("GRANT TEMPORARY ON DATABASE " + fixture.database
          + " TO risk_service_runtime");
      runtimeSql.execute("CREATE TEMP TABLE unauthorized_275 (id integer)");
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime));
      adminSql.execute("REVOKE TEMPORARY ON DATABASE " + fixture.database
          + " FROM risk_service_runtime");
      adminSql.execute("GRANT CREATE ON SCHEMA public TO risk_service_migrator");
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime));
    }
  }

  @Test
  void publicReservedSchemaDriftBlocksReentry() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin();
        var runtime = fixture.login(Principal.RISK_RUNTIME);
        var sql = admin.createStatement()) {
      assertEquals(1, fixture.installRisk(admin, runtime));
      sql.execute("GRANT USAGE ON SCHEMA public TO PUBLIC");
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime));
    }
  }

  @Test
  void unexpectedCrossSchemaCannotBypassMigrationPreflight() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin();
        var runtime = fixture.login(Principal.RISK_RUNTIME);
        var adminSql = admin.createStatement(); var runtimeSql = runtime.createStatement()) {
      adminSql.execute("CREATE SCHEMA rogue_275");
      adminSql.execute("GRANT USAGE, CREATE ON SCHEMA rogue_275 TO risk_service_runtime");
      runtimeSql.execute("CREATE TABLE rogue_275.unauthorized (id integer)");
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime));
      try (var rows = adminSql.executeQuery("SELECT to_regclass('risk_service.sample_event')")) {
        assertTrue(rows.next());
        assertNull(rows.getObject(1));
      }
    }
  }

  @Test
  void ordinarySchemaNamesResemblingPgTempNeverBypassInventory() throws Exception {
    for (var schema : List.of("pgxtempyevil", "pgxtoastxtempzevil")) {
      try (var fixture = new Fixture(); var admin = fixture.admin();
          var runtime = fixture.login(Principal.RISK_RUNTIME);
          var adminSql = admin.createStatement();
          var runtimeSql = runtime.createStatement()) {
        adminSql.execute("CREATE SCHEMA " + schema);
        adminSql.execute("GRANT USAGE, CREATE ON SCHEMA " + schema
            + " TO risk_service_runtime");
        runtimeSql.execute("CREATE TABLE " + schema + ".unauthorized (id integer)");
        assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime));
        try (var rows = adminSql.executeQuery(
            "SELECT to_regclass('risk_service.sample_event')")) {
          assertTrue(rows.next());
          assertNull(rows.getObject(1));
        }
      }
    }
  }

  @Test
  void revokedDatabaseConnectCannotPassWithAnExistingRuntimeSession() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin();
        var runtime = fixture.login(Principal.RISK_RUNTIME);
        var adminSql = admin.createStatement(); var runtimeSql = runtime.createStatement()) {
      for (var principal : List.of(Principal.RISK_RUNTIME, Principal.ACCOUNT_RUNTIME)) {
        adminSql.execute("REVOKE CONNECT ON DATABASE " + fixture.database
            + " FROM " + principal.role());
        try (var rows = runtimeSql.executeQuery("SELECT 1")) {
          assertTrue(rows.next());
          assertEquals(1, rows.getInt(1));
        }
        assertThrows(SQLException.class, () -> {
          try (var forbiddenLogin = fixture.login(principal)) {
            // A fresh session must not survive the revoked CONNECT privilege.
          }
        });
        assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime));
        adminSql.execute("GRANT CONNECT ON DATABASE " + fixture.database
            + " TO " + principal.role());
      }
      try (var rows = adminSql.executeQuery(
          "SELECT to_regclass('risk_service.sample_event')")) {
        assertTrue(rows.next());
        assertNull(rows.getObject(1));
      }
    }
  }

  @Test
  void databaseConnectGrantOptionCannotPassMigrationReentry() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin();
        var runtime = fixture.login(Principal.RISK_RUNTIME);
        var adminSql = admin.createStatement(); var runtimeSql = runtime.createStatement()) {
      assertEquals(1, fixture.installRisk(admin, runtime));
      adminSql.execute("GRANT CONNECT ON DATABASE " + fixture.database
          + " TO risk_service_runtime WITH GRANT OPTION");
      runtimeSql.execute("GRANT CONNECT ON DATABASE " + fixture.database + " TO pg_monitor");
      runtimeSql.execute("REVOKE CONNECT ON DATABASE " + fixture.database + " FROM pg_monitor");
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime));
    }
  }

  @Test
  void unexpectedDatabaseAclGranteeBlocksMigrationReentry() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin();
        var runtime = fixture.login(Principal.RISK_RUNTIME);
        var adminSql = admin.createStatement()) {
      assertEquals(1, fixture.installRisk(admin, runtime));
      adminSql.execute("GRANT CONNECT ON DATABASE " + fixture.database + " TO pg_monitor");
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime));
    }
  }

  @Test
  void unexpectedReservedSchemaAclGranteeBlocksMigrationReentry() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin();
        var runtime = fixture.login(Principal.RISK_RUNTIME);
        var adminSql = admin.createStatement()) {
      assertEquals(1, fixture.installRisk(admin, runtime));
      adminSql.execute("GRANT USAGE ON SCHEMA public TO pg_monitor");
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime));
    }
  }

  @Test
  void implicitPublicExecuteOnTransferredFunctionBlocksRerun() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin();
        var runtime = fixture.login(Principal.RISK_RUNTIME);
        var sql = admin.createStatement()) {
      assertEquals(1, fixture.installRisk(admin, runtime));
      sql.execute(
          "CREATE FUNCTION risk_service.transferred_marker() RETURNS integer "
              + "LANGUAGE SQL AS $$ SELECT 12 $$");
      sql.execute(
          "ALTER FUNCTION risk_service.transferred_marker() OWNER TO risk_service_migrator");
      try (var rows =
          sql.executeQuery(
              "SELECT has_function_privilege("
                  + "'risk_service_runtime','risk_service.transferred_marker()','EXECUTE')")) {
        assertTrue(rows.next());
        assertTrue(rows.getBoolean(1));
      }
      assertThrows(IllegalStateException.class, () -> fixture.installRisk(admin, runtime));
    }
  }

  @Test
  void migratorProviderCannotSwapToPrivilegedCredentialsAfterFirstCheck() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin();
        var runtime = fixture.login(Principal.RISK_RUNTIME)) {
      final var changingProvider = new PGSimpleDataSource() {
        private int connections;

        @Override
        public Connection getConnection() throws SQLException {
          return ++connections == 1 ? fixture.login(Principal.RISK_MIGRATOR) : fixture.admin();
        }
      };
      assertThrows(IllegalStateException.class, () -> PostgresMigration.install(admin,
          fixture.ownership(), changingProvider, runtime, PostgresMigration.Owner.RISK,
          "classpath:pg275/risk", fixture.riskPolicy()));
      try (var sql = admin.createStatement();
          var rows = sql.executeQuery("SELECT to_regclass('risk_service.sample_event')")) {
        assertTrue(rows.next());
        assertNull(rows.getObject(1));
      }
    }
  }

  private static final class FailingGrantConnection {
    private final Connection delegate;
    private final boolean rollbackFails;
    private int grantCalls;
    private int autoCommitRestores;

    private FailingGrantConnection(Connection delegate, boolean rollbackFails) {
      this.delegate = delegate;
      this.rollbackFails = rollbackFails;
    }

    private Connection proxy() {
      return (Connection) Proxy.newProxyInstance(getClass().getClassLoader(),
          new Class<?>[] {Connection.class}, (_, method, args) -> {
            if ("rollback".equals(method.getName()) && rollbackFails) {
              throw new SQLException("Injected rollback failure");
            }
            if ("setAutoCommit".equals(method.getName()) && Boolean.TRUE.equals(args[0])) {
              autoCommitRestores++;
            }
            if ("createStatement".equals(method.getName())) {
              final var statement = (Statement) invoke(delegate, method, args);
              return statementProxy(statement);
            }
            return invoke(delegate, method, args);
          });
    }

    private Statement statementProxy(Statement statement) {
      return (Statement) Proxy.newProxyInstance(getClass().getClassLoader(),
          new Class<?>[] {Statement.class}, (_, method, args) -> {
            if ("execute".equals(method.getName()) && args[0] instanceof String sql
                && sql.startsWith("GRANT ") && ++grantCalls == 2) {
              throw new SQLException("Injected second GRANT failure");
            }
            return invoke(statement, method, args);
          });
    }

    private static Object invoke(Object delegate, Method method, Object[] args) throws Throwable {
      try {
        return method.invoke(delegate, args);
      } catch (InvocationTargetException exception) {
        throw exception.getCause();
      }
    }
  }

  private static final class Fixture implements AutoCloseable {
    private final UUID runId = UUID.randomUUID();
    private final UUID otherRunId = UUID.randomUUID();
    private final String database = "simplematch_run_" + runId.toString().replace("-", "");
    private final EnumMap<Principal, char[]> passwords = new EnumMap<>(Principal.class);
    private final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:18.4")
        .withDatabaseName(database);
    private final String systemIdentifier;

    private Fixture() throws Exception {
      try {
        postgres.withLabel("simplematch.issue", "275");
        postgres.withLabel("simplematch.run", runId.toString());
        postgres.withCommand("postgres", "-c", "cluster_name=" + database);
        postgres.withStartupTimeout(Duration.ofSeconds(90));
        postgres.start();
        for (var principal : Principal.values()) {
          passwords.put(principal, ("test-275-" + UUID.randomUUID()).toCharArray());
        }
        try (var admin = admin();
            var sql = admin.createStatement();
            var rows =
                sql.executeQuery("SELECT system_identifier::text FROM pg_control_system()")) {
          assertTrue(rows.next());
          systemIdentifier = rows.getString(1);
          PostgresBootstrap.provision(admin, ownership(),
              principal -> passwords.get(principal).clone());
        }
      } catch (Exception | Error failure) {
        try {
          close();
        } catch (RuntimeException cleanupFailure) {
          failure.addSuppressed(cleanupFailure);
        }
        throw failure;
      }
    }

    private RunOwnership ownership() {
      return new RunOwnership(runId, database, systemIdentifier);
    }

    private Connection admin() throws SQLException {
      return DriverManager.getConnection(postgres.getJdbcUrl(),
          postgres.getUsername(), postgres.getPassword());
    }

    private Connection login(Principal principal) throws SQLException {
      return DriverManager.getConnection(postgres.getJdbcUrl(), principal.role(),
          new String(passwords.get(principal)));
    }

    private String jdbcUrlInDatabase(String databaseName) {
      return postgres.getJdbcUrl().replace("/" + database, "/" + databaseName);
    }

    private Connection adminInDatabase(String databaseName) throws SQLException {
      return DriverManager.getConnection(jdbcUrlInDatabase(databaseName),
          postgres.getUsername(), postgres.getPassword());
    }

    private Connection loginInDatabase(String databaseName, Principal principal)
        throws SQLException {
      return DriverManager.getConnection(jdbcUrlInDatabase(databaseName), principal.role(),
          new String(passwords.get(principal)));
    }

    private Connection loginRole(String role) throws SQLException {
      return login(principalFor(role));
    }

    private static Principal principalFor(String role) {
      for (var principal : Principal.values()) {
        if (principal.role().equals(role)) {
          return principal;
        }
      }
      throw new IllegalArgumentException("Unknown test principal");
    }

    private PGSimpleDataSource migratorRole(String role) {
      return migrator(principalFor(role));
    }

    private PostgresMigration.Policy riskPolicy() {
      return new PostgresMigration.Policy(
          List.of(
              new PostgresMigration.TableGrant(
                  "sample_event",
                  Set.of(
                      PostgresMigration.TablePrivilege.SELECT,
                      PostgresMigration.TablePrivilege.INSERT)),
              new PostgresMigration.TableGrant(
                  "sample_identity",
                  Set.of(
                      PostgresMigration.TablePrivilege.SELECT,
                      PostgresMigration.TablePrivilege.INSERT))),
          List.of(
              new PostgresMigration.SequenceGrant(
                  "sample_sequence", Set.of(PostgresMigration.SequencePrivilege.USAGE))),
          List.of(new PostgresMigration.FunctionGrant("sample_marker()")));
    }

    private int installRisk(Connection administrator, Connection runtime) throws SQLException {
      return PostgresMigration.install(administrator, ownership(),
          migrator(Principal.RISK_MIGRATOR), runtime,
          PostgresMigration.Owner.RISK, "classpath:pg275/risk", riskPolicy());
    }

    private PGSimpleDataSource migrator(Principal principal) {
      final var source = new PGSimpleDataSource();
      source.setUrl(postgres.getJdbcUrl());
      source.setUser(principal.role());
      source.setPassword(new String(passwords.get(principal)));
      return source;
    }

    @Override
    public void close() {
      try {
        postgres.close();
      } finally {
        passwords.values().forEach(password -> Arrays.fill(password, '\0'));
      }
    }
  }
}
