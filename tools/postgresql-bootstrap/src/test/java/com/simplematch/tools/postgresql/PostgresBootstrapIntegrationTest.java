package com.simplematch.tools.postgresql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.junit.jupiter.api.Test;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Real PostgreSQL 18.4 authentication, catalog, privilege and secret-log contract tests. */
class PostgresBootstrapIntegrationTest {
  private static final String REJECTED_TEST_PASSWORD = "intentionally-incorrect-login-secret";
  private static final Logger POSTGRES_DRIVER_LOGGER = Logger.getLogger("org.postgresql");

  @Test
  void freshOwnedClusterCreatesIsolatedSchemaAndRuntimeLogins() throws Exception {
    try (var fixture = new Fixture(false);
        var admin = fixture.admin()) {
      fixture.provision(admin);
      for (var principal : PostgresBootstrap.Principal.values()) {
        try (var session = fixture.login(principal);
            var statement = session.createStatement();
            var rows = statement.executeQuery("SELECT session_user, current_user")) {
          assertTrue(rows.next());
          assertEquals(principal.role(), rows.getString(1));
          assertEquals(principal.role(), rows.getString(2));
        }
        try (var statement =
            admin.prepareStatement(
                "SELECT rolcreatedb, rolcreaterole, rolsuper, rolbypassrls, rolreplication "
                    + "FROM pg_roles WHERE rolname=?")) {
          statement.setString(1, principal.role());
          try (var rows = statement.executeQuery()) {
            assertTrue(rows.next());
            for (int index = 1; index <= 4; index++) {
              assertFalse(rows.getBoolean(index));
            }
            assertEquals(
                principal == PostgresBootstrap.Principal.RISK_CDC
                    || principal == PostgresBootstrap.Principal.ACCOUNT_CDC,
                rows.getBoolean(5));
          }
        }
      }
      assertEquals(
          14,
          count(
              admin,
              "SELECT count(*) FROM pg_roles WHERE rolname LIKE '%_runtime' "
                  + "OR rolname LIKE '%_migrator' OR rolname IN "
                  + "('risk_service_cdc','account_service_cdc')"));
      assertEquals(
          6,
          count(
              admin,
              "SELECT count(*) FROM pg_namespace WHERE nspname IN ('risk_service',"
                  + "'account_service','persistence','query_service',"
                  + "'quickfix_gateway','unified_market_data')"));
      assertEquals(
          0,
          count(
              admin,
              "SELECT count(*) FROM pg_namespace WHERE nspname IN "
                  + "('market_data_projection','marketdata_streamer')"));
    }
  }

  @Test
  void authenticatedRuntimesCannotEscalateOrAccessOtherServices() throws Exception {
    try (var fixture = new Fixture(false);
        var admin = fixture.admin()) {
      fixture.provision(admin);
      try (var migrator = fixture.login(PostgresBootstrap.Principal.RISK_MIGRATOR);
          var statement = migrator.createStatement()) {
        statement.execute("CREATE TABLE risk_service.private_probe (id bigint PRIMARY KEY)");
        statement.execute(
            "CREATE FUNCTION risk_service.private_function() "
                + "RETURNS bigint LANGUAGE SQL AS 'SELECT 1::bigint'");
      }
      for (var principal : PostgresBootstrap.Principal.values()) {
        if (principal.name().endsWith("_MIGRATOR")) {
          continue;
        }
        try (var runtime = fixture.login(principal)) {
          final String otherSchema =
              "risk_service".equals(principal.schema()) ? "account_service" : "risk_service";
          denied(runtime, "SET ROLE risk_service_migrator");
          denied(runtime, "SET ROLE " + fixture.postgres.getUsername());
          denied(runtime, "CREATE ROLE bootstrap_escalated LOGIN");
          denied(runtime, "CREATE SCHEMA bootstrap_intrusion");
          denied(runtime, "CREATE TABLE " + principal.schema() + ".bootstrap_intrusion(id int)");
          denied(runtime, "CREATE TABLE " + otherSchema + ".bootstrap_intrusion(id int)");
          denied(runtime, "CREATE DATABASE bootstrap_intrusion");
          denied(runtime, "CREATE PUBLICATION bootstrap_intrusion FOR ALL TABLES");
          denied(runtime, "SELECT * FROM " + otherSchema + ".private_probe");
          if (!principal.name().endsWith("_CDC")) {
            denied(runtime, "SELECT pg_create_physical_replication_slot('bootstrap_intrusion')");
          }
          if ("risk_service".equals(principal.schema())) {
            denied(runtime, "SELECT risk_service.private_function()");
            denied(runtime, "ALTER TABLE risk_service.private_probe ADD COLUMN altered boolean");
          }
        }
      }
    }
  }

  @Test
  void authenticatedMigratorsCannotManageRolesOrOtherSchemas() throws Exception {
    try (var fixture = new Fixture(false);
        var admin = fixture.admin()) {
      fixture.provision(admin);
      for (var principal : PostgresBootstrap.Principal.values()) {
        if (!principal.name().endsWith("_MIGRATOR")) {
          continue;
        }
        try (var migrator = fixture.login(principal)) {
          final String otherSchema =
              "risk_service".equals(principal.schema()) ? "account_service" : "risk_service";
          final String otherRole =
              "risk_service".equals(principal.schema())
                  ? "account_service_migrator"
                  : "risk_service_migrator";
          denied(migrator, "CREATE ROLE unexpected_role NOLOGIN");
          denied(migrator, "SET ROLE " + otherRole);
          denied(migrator, "CREATE TABLE " + otherSchema + ".unexpected_table (id int)");
          denied(migrator, "CREATE DATABASE unexpected_database");
        }
      }
    }
  }

  @Test
  void matchingOwnedReentryPreservesPasswordsAndRejectsChangedCredential() throws Exception {
    try (var fixture = new Fixture(false);
        var admin = fixture.admin()) {
      fixture.provision(admin);
      final String original = verifier(admin, PostgresBootstrap.Principal.RISK_RUNTIME);
      fixture.provision(admin);
      assertEquals(original, verifier(admin, PostgresBootstrap.Principal.RISK_RUNTIME));
      fixture.wrongPassword = true;
      final var rejected =
          assertThrows(IllegalStateException.class, () -> fixture.provision(admin));
      assertFalse(rejected.getMessage().contains("test-only"));
      fixture.wrongPassword = false;
      fixture.provision(admin);
    }
  }

  @Test
  void unicodeCredentialsUsePostgresqlScramPreparation() throws Exception {
    try (var fixture = new Fixture(false);
        var admin = fixture.admin()) {
      final var principal = PostgresBootstrap.Principal.RISK_RUNTIME;
      final char[] earlier =
          fixture.passwords.put(
              principal, "test-only-reliable\u00adunicode-password-274".toCharArray());
      Arrays.fill(earlier, '\0');
      fixture.provision(admin);
      try (var runtime = fixture.login(principal);
          var statement = runtime.createStatement();
          var rows = statement.executeQuery("SELECT session_user")) {
        assertTrue(rows.next());
        assertEquals(principal.role(), rows.getString(1));
      }
    }
  }

  @Test
  void incorrectClientPasswordsCannotAuthenticateAsAnyPrincipal() throws Exception {
    try (var fixture = new Fixture(false);
        var admin = fixture.admin()) {
      fixture.provision(admin);
      for (var principal : PostgresBootstrap.Principal.values()) {
        final SQLException rejected =
            assertThrows(
                SQLException.class,
                () ->
                    DriverManager.getConnection(
                        fixture.postgres.getJdbcUrl(),
                        principal.role(),
                        UUID.randomUUID().toString()));
        assertEquals(
            "28P01",
            rejected.getSQLState(),
            "Password authentication was not enforced for " + principal.role());
      }
    }
  }

  @Test
  void sharedRuntimeAndMigratorCredentialsAreRejectedBeforeRoleCreation() throws Exception {
    try (var fixture = new Fixture(false);
        var admin = fixture.admin()) {
      final var runtime = PostgresBootstrap.Principal.RISK_RUNTIME;
      final var migrator = PostgresBootstrap.Principal.RISK_MIGRATOR;
      final char[] previous =
          fixture.passwords.put(migrator, fixture.passwords.get(runtime).clone());
      Arrays.fill(previous, '\0');
      assertThrows(IllegalArgumentException.class, () -> fixture.provision(admin));
      assertEquals(
          0, count(admin, "SELECT count(*) FROM pg_roles WHERE rolname='risk_service_runtime'"));
    }
  }

  @Test
  void saslprepEquivalentCredentialsAreRejectedBeforeRoleCreation() throws Exception {
    try (var fixture = new Fixture(false);
        var admin = fixture.admin()) {
      final var runtime = PostgresBootstrap.Principal.RISK_RUNTIME;
      final var migrator = PostgresBootstrap.Principal.RISK_MIGRATOR;
      final char[] first =
          fixture.passwords.put(runtime, "test-only-safe-unicode-password-274".toCharArray());
      final char[] second =
          fixture.passwords.put(
              migrator, "test-only-safe-\u00adunicode-password-274".toCharArray());
      Arrays.fill(first, '\0');
      Arrays.fill(second, '\0');
      assertThrows(IllegalArgumentException.class, () -> fixture.provision(admin));
      assertEquals(
          0, count(admin, "SELECT count(*) FROM pg_roles WHERE rolname='risk_service_runtime'"));
    }
  }

  @Test
  void preexistingRoleOrUnexpectedMembershipFailsClosed() throws Exception {
    try (var fixture = new Fixture(false);
        var admin = fixture.admin()) {
      try (var statement = admin.createStatement()) {
        statement.execute("CREATE ROLE risk_service_runtime LOGIN");
      }
      assertThrows(IllegalStateException.class, () -> fixture.provision(admin));
      assertEquals(
          0,
          count(admin, "SELECT count(*) FROM pg_namespace WHERE nspname='simplematch_bootstrap'"));
    }
    try (var fixture = new Fixture(false);
        var admin = fixture.admin()) {
      fixture.provision(admin);
      try (var statement = admin.createStatement()) {
        statement.execute("GRANT risk_service_migrator TO risk_service_runtime");
      }
      assertThrows(IllegalStateException.class, () -> fixture.provision(admin));
      assertEquals(
          1,
          count(
              admin,
              "SELECT count(*) FROM pg_auth_members m "
                  + "JOIN pg_roles r ON m.member=r.oid WHERE r.rolname='risk_service_runtime'"));
    }
  }

  @Test
  void unrecognizedClusterRoleBlocksFreshAndRepeatedBootstrap() throws Exception {
    try (var fixture = new Fixture(false);
        var admin = fixture.admin()) {
      try (var statement = admin.createStatement()) {
        statement.execute("CREATE ROLE unrelated_cluster_login NOLOGIN");
      }
      assertThrows(IllegalStateException.class, () -> fixture.provision(admin));
      assertEquals(
          0,
          count(admin, "SELECT count(*) FROM pg_namespace WHERE nspname='simplematch_bootstrap'"));
    }
    try (var fixture = new Fixture(false);
        var admin = fixture.admin()) {
      fixture.provision(admin);
      try (var statement = admin.createStatement()) {
        statement.execute("CREATE ROLE unrelated_cluster_login NOLOGIN");
      }
      assertThrows(IllegalStateException.class, () -> fixture.provision(admin));
    }
  }

  @Test
  void extraSchemaAndPredefinedRoleGrantsCannotPassReentry() throws Exception {
    try (var fixture = new Fixture(false);
        var admin = fixture.admin()) {
      fixture.provision(admin);
      try (var statement = admin.createStatement()) {
        statement.execute("CREATE SCHEMA unexpected_schema");
      }
      assertThrows(IllegalStateException.class, () -> fixture.provision(admin));
    }
    try (var fixture = new Fixture(false);
        var admin = fixture.admin()) {
      fixture.provision(admin);
      try (var statement = admin.createStatement()) {
        statement.execute("GRANT USAGE ON SCHEMA risk_service TO pg_monitor");
      }
      assertThrows(IllegalStateException.class, () -> fixture.provision(admin));
    }
  }

  @Test
  void ordinarySchemasResemblingTemporaryNamespacesCannotBypassBootstrap() throws Exception {
    try (var fixture = new Fixture(false);
        var admin = fixture.admin();
        var statement = admin.createStatement()) {
      statement.execute("CREATE SCHEMA pgxtempyevil");
      assertThrows(IllegalStateException.class, () -> fixture.provision(admin));
      assertEquals(
          0,
          count(admin, "SELECT count(*) FROM pg_namespace WHERE nspname='simplematch_bootstrap'"));
    }
    try (var fixture = new Fixture(false);
        var admin = fixture.admin();
        var statement = admin.createStatement()) {
      fixture.provision(admin);
      statement.execute("CREATE SCHEMA pgxtoastxtempzevil");
      statement.execute(
          "GRANT USAGE, CREATE ON SCHEMA pgxtoastxtempzevil " + "TO risk_service_runtime");
      try (var runtime = fixture.login(PostgresBootstrap.Principal.RISK_RUNTIME);
          var runtimeSql = runtime.createStatement()) {
        runtimeSql.execute("CREATE TABLE pgxtoastxtempzevil.unauthorized (id integer)");
      }
      assertThrows(IllegalStateException.class, () -> fixture.provision(admin));
    }
  }

  @Test
  void databaseGrantToUnapprovedPredefinedRoleCannotPassReentry() throws Exception {
    try (var fixture = new Fixture(false);
        var admin = fixture.admin()) {
      fixture.provision(admin);
      try (var statement = admin.createStatement()) {
        statement.execute("GRANT CREATE ON DATABASE \"" + fixture.database + "\" TO pg_monitor");
      }
      assertThrows(IllegalStateException.class, () -> fixture.provision(admin));
    }
  }

  @Test
  void runtimeDatabaseGrantOptionDriftCannotPassReentry() throws Exception {
    try (var fixture = new Fixture(false);
        var admin = fixture.admin()) {
      fixture.provision(admin);
      try (var statement = admin.createStatement()) {
        statement.execute(
            "GRANT CONNECT ON DATABASE \""
                + fixture.database
                + "\" TO risk_service_runtime WITH GRANT OPTION");
      }
      assertThrows(IllegalStateException.class, () -> fixture.provision(admin));
    }
  }

  @Test
  void postgresWithoutOutOfBandRunMarkerIsNotOwned() throws Exception {
    try (var fixture = new Fixture(false, false);
        var admin = fixture.admin()) {
      assertThrows(IllegalStateException.class, () -> fixture.provision(admin));
      assertEquals(
          0,
          count(admin, "SELECT count(*) FROM pg_namespace WHERE nspname='simplematch_bootstrap'"));
    }
  }

  @Test
  void preexistingFunctionOrTypeInPublicSchemaPreventsFreshBootstrap() throws Exception {
    try (var fixture = new Fixture(false);
        var admin = fixture.admin()) {
      try (var statement = admin.createStatement()) {
        statement.execute(
            "CREATE FUNCTION public.unexpected_function() RETURNS int "
                + "LANGUAGE SQL AS 'SELECT 7'");
      }
      assertThrows(IllegalStateException.class, () -> fixture.provision(admin));
    }
    try (var fixture = new Fixture(false);
        var admin = fixture.admin()) {
      try (var statement = admin.createStatement()) {
        statement.execute("CREATE TYPE public.unexpected_type AS ENUM ('unexpected')");
      }
      assertThrows(IllegalStateException.class, () -> fixture.provision(admin));
    }
  }

  @Test
  void preexistingPublicCollationPreventsFreshBootstrap() throws Exception {
    try (var fixture = new Fixture(false);
        var admin = fixture.admin()) {
      try (var statement = admin.createStatement()) {
        statement.execute(
            "CREATE COLLATION public.unexpected_collation " + "(provider = libc, locale = 'C')");
      }
      assertThrows(IllegalStateException.class, () -> fixture.provision(admin));
      assertEquals(
          0,
          count(admin, "SELECT count(*) FROM pg_namespace WHERE nspname='simplematch_bootstrap'"));
    }
  }

  @Test
  void publicRelationAddedAfterBootstrapPreventsReentry() throws Exception {
    try (var fixture = new Fixture(false);
        var admin = fixture.admin()) {
      fixture.provision(admin);
      try (var statement = admin.createStatement()) {
        statement.execute("CREATE TABLE public.unexpected_table (id integer)");
      }
      assertThrows(IllegalStateException.class, () -> fixture.provision(admin));
    }
  }

  @Test
  void unownedBootstrapViewIsRejectedBeforeItsQueryCanExecute() throws Exception {
    try (var fixture = new Fixture(false);
        var admin = fixture.admin()) {
      try (var statement = admin.createStatement()) {
        statement.execute("CREATE SCHEMA simplematch_bootstrap");
        statement.execute("CREATE SEQUENCE public.unexpected_probe");
        statement.execute(
            "CREATE VIEW simplematch_bootstrap.identity AS "
                + "SELECT gen_random_uuid() AS run_id, current_database() AS database_name, "
                + "system_identifier::text AS system_identifier "
                + "FROM pg_control_system() WHERE nextval('public.unexpected_probe') > 0");
      }
      assertThrows(IllegalStateException.class, () -> fixture.provision(admin));
      try (var statement = admin.createStatement();
          var rows = statement.executeQuery("SELECT is_called FROM public.unexpected_probe")) {
        assertTrue(rows.next());
        assertFalse(rows.getBoolean(1), "Untrusted bootstrap view was evaluated");
      }
    }
  }

  @Test
  void ownerOrRunIdentifierMismatchIsRejectedWithoutRepair() throws Exception {
    try (var fixture = new Fixture(false);
        var admin = fixture.admin()) {
      fixture.provision(admin);
      try (var statement = admin.createStatement()) {
        statement.execute("ALTER SCHEMA risk_service OWNER TO " + fixture.postgres.getUsername());
      }
      assertThrows(IllegalStateException.class, () -> fixture.provision(admin));
      assertThrows(
          IllegalArgumentException.class,
          () ->
              new PostgresBootstrap.RunOwnership(
                  UUID.randomUUID(), fixture.database, fixture.systemIdentifier));
      assertThrows(
          IllegalStateException.class,
          () ->
              PostgresBootstrap.provision(
                  admin,
                  new PostgresBootstrap.RunOwnership(
                      fixture.runId, fixture.database, "12345678901234567890"),
                  principal -> fixture.passwords.get(principal).clone()));
    }
  }

  @Test
  void alteredFunctionDefaultsCannotPassReentry() throws Exception {
    try (var fixture = new Fixture(false);
        var admin = fixture.admin()) {
      fixture.provision(admin);
      try (var statement = admin.createStatement()) {
        statement.execute(
            "ALTER DEFAULT PRIVILEGES FOR ROLE risk_service_migrator "
                + "GRANT EXECUTE ON FUNCTIONS TO PUBLIC");
      }
      assertThrows(IllegalStateException.class, () -> fixture.provision(admin));
    }
  }

  @Test
  void schemaSpecificFunctionDefaultsCannotRestorePublicExecute() throws Exception {
    try (var fixture = new Fixture(false);
        var admin = fixture.admin()) {
      fixture.provision(admin);
      try (var statement = admin.createStatement()) {
        statement.execute(
            "ALTER DEFAULT PRIVILEGES FOR ROLE risk_service_migrator "
                + "IN SCHEMA risk_service GRANT EXECUTE ON FUNCTIONS TO PUBLIC");
      }
      assertThrows(IllegalStateException.class, () -> fixture.provision(admin));
    }
  }

  @Test
  void unexpectedDefaultTableGrantsCannotPassReentry() throws Exception {
    try (var fixture = new Fixture(false);
        var admin = fixture.admin()) {
      fixture.provision(admin);
      try (var statement = admin.createStatement()) {
        statement.execute(
            "ALTER DEFAULT PRIVILEGES FOR ROLE risk_service_migrator "
                + "GRANT SELECT ON TABLES TO account_service_runtime");
      }
      assertThrows(IllegalStateException.class, () -> fixture.provision(admin));
    }
  }

  @Test
  void publicAndBootstrapSchemaAclDriftFailsClosed() throws Exception {
    try (var fixture = new Fixture(false);
        var admin = fixture.admin()) {
      fixture.provision(admin);
      try (var statement = admin.createStatement()) {
        statement.execute("GRANT CREATE ON SCHEMA public TO risk_service_runtime");
      }
      assertThrows(IllegalStateException.class, () -> fixture.provision(admin));
    }
    try (var fixture = new Fixture(false);
        var admin = fixture.admin()) {
      fixture.provision(admin);
      try (var statement = admin.createStatement()) {
        statement.execute("GRANT USAGE ON SCHEMA simplematch_bootstrap TO PUBLIC");
      }
      assertThrows(IllegalStateException.class, () -> fixture.provision(admin));
    }
  }

  @Test
  void runtimeSchemaGrantOptionDriftCannotPassReentry() throws Exception {
    try (var fixture = new Fixture(false);
        var admin = fixture.admin()) {
      fixture.provision(admin);
      try (var statement = admin.createStatement()) {
        statement.execute(
            "GRANT USAGE ON SCHEMA risk_service " + "TO risk_service_runtime WITH GRANT OPTION");
      }
      assertThrows(IllegalStateException.class, () -> fixture.provision(admin));
    }
  }

  @Test
  void bootstrapIdentityTableCannotBeGrantedToRuntime() throws Exception {
    try (var fixture = new Fixture(false);
        var admin = fixture.admin()) {
      fixture.provision(admin);
      try (var statement = admin.createStatement()) {
        statement.execute(
            "GRANT SELECT ON simplematch_bootstrap.identity " + "TO risk_service_runtime");
      }
      assertThrows(IllegalStateException.class, () -> fixture.provision(admin));
    }
  }

  @Test
  void unexpectedBootstrapMetadataObjectsCannotPassReentry() throws Exception {
    try (var fixture = new Fixture(false);
        var admin = fixture.admin()) {
      fixture.provision(admin);
      try (var statement = admin.createStatement()) {
        statement.execute("CREATE TABLE simplematch_bootstrap.unexpected_extra (id int)");
      }
      assertThrows(IllegalStateException.class, () -> fixture.provision(admin));
    }
  }

  @Test
  void bootstrapMetadataCollationCannotPassReentry() throws Exception {
    try (var fixture = new Fixture(false);
        var admin = fixture.admin()) {
      fixture.provision(admin);
      try (var statement = admin.createStatement()) {
        statement.execute(
            "CREATE COLLATION simplematch_bootstrap.unexpected_collation "
                + "(provider = libc, locale = 'C')");
      }
      assertThrows(IllegalStateException.class, () -> fixture.provision(admin));
    }
  }

  @Test
  void missingOrAlteredBootstrapIdentityPrimaryKeyCannotPassReentry() throws Exception {
    try (var fixture = new Fixture(false);
        var admin = fixture.admin()) {
      fixture.provision(admin);
      try (var statement = admin.createStatement()) {
        statement.execute(
            "ALTER TABLE simplematch_bootstrap.identity " + "DROP CONSTRAINT identity_pkey");
        statement.execute(
            "CREATE INDEX identity_pkey ON " + "simplematch_bootstrap.identity (database_name)");
      }
      assertThrows(IllegalStateException.class, () -> fixture.provision(admin));
    }
  }

  @Test
  void unsafeJdbcTraceSettingsRefuseCredentialProvisioning() throws Exception {
    try (var fixture = new Fixture(false);
        var admin = fixture.admin()) {
      final Level previous = POSTGRES_DRIVER_LOGGER.getLevel();
      try {
        POSTGRES_DRIVER_LOGGER.setLevel(Level.FINEST);
        final var rejected =
            assertThrows(IllegalStateException.class, () -> fixture.provision(admin));
        assertFalse(rejected.getMessage().contains("test-only"));
      } finally {
        POSTGRES_DRIVER_LOGGER.setLevel(previous);
      }
      assertEquals(
          0,
          count(admin, "SELECT count(*) FROM pg_namespace WHERE nspname='simplematch_bootstrap'"));
      fixture.provision(admin);
    }
  }

  @Test
  void encryptedPasswordProvisioningDoesNotEnterServerStatementLogs() throws Exception {
    try (var fixture = new Fixture(true);
        var admin = fixture.admin()) {
      fixture.provision(admin);
      fixture.provision(admin);
      final String logs = fixture.postgres.getLogs();
      assertFalse(logs.contains("ALTER ROLE"), "Password-changing SQL was logged");
      for (var principal : PostgresBootstrap.Principal.values()) {
        assertFalse(
            logs.contains(new String(fixture.passwords.get(principal))),
            "Plaintext password in server logs");
        assertFalse(logs.contains(verifier(admin, principal)), "SCRAM verifier in server logs");
      }
    }
  }

  @Test
  void actualBootstrapExecutableUsesOnlyEnvironmentCredentialsAndRedactsFailures()
      throws Exception {
    try (var fixture = new Fixture(true);
        var admin = fixture.admin()) {
      try (var statement = admin.createStatement();
          var settings =
              statement.executeQuery(
                  "SELECT current_setting('log_statement'), "
                      + "current_setting('log_min_duration_statement'), "
                      + "current_setting('log_parameter_max_length'), "
                      + "current_setting('logging_collector'), current_setting('log_destination'), "
                      + "current_setting('shared_preload_libraries'), "
                      + "current_setting('session_preload_libraries'), "
                      + "current_setting('local_preload_libraries'), "
                      + "(SELECT count(*) FROM pg_extension WHERE extname='pgaudit')")) {
        assertTrue(settings.next());
        assertEquals("all", settings.getString(1));
        assertEquals("0", settings.getString(2));
        assertEquals("-1", settings.getString(3));
        assertEquals("off", settings.getString(4));
        assertEquals("stderr", settings.getString(5));
        assertTrue(settings.getString(6).isBlank());
        assertTrue(settings.getString(7).isBlank());
        assertTrue(settings.getString(8).isBlank());
        assertEquals(0, settings.getInt(9));
      }
      final var successful = runExecutable(fixture, false);
      assertEquals(0, successful.exitCode());
      assertEquals("PostgreSQL role and schema inventory verified", successful.output().trim());
      assertEquals(
          14,
          count(
              admin,
              "SELECT count(*) FROM pg_roles WHERE rolname LIKE '%_runtime' "
                  + "OR rolname LIKE '%_migrator' OR rolname IN "
                  + "('risk_service_cdc','account_service_cdc')"));
      final var rejected = runExecutable(fixture, true);
      assertEquals(1, rejected.exitCode());
      assertEquals(
          "PostgreSQL bootstrap rejected; no credential details emitted", rejected.output().trim());
      final String serverLogs = fixture.postgres.getLogs();
      assertTrue(
          serverLogs.contains("SELECT current_database(), system_identifier::text"),
          "Bootstrap child cluster validation query was not logged");
      assertFalse(serverLogs.contains("ALTER ROLE"), "Password-changing SQL reached server logs");
      assertFalse(
          serverLogs.contains(fixture.postgres.getPassword()),
          "Administrator password reached server logs");
      assertFalse(
          serverLogs.contains(REJECTED_TEST_PASSWORD),
          "Rejected test password reached server logs");
      for (var principal : PostgresBootstrap.Principal.values()) {
        assertFalse(
            serverLogs.contains(new String(fixture.passwords.get(principal))),
            "Injected role password reached server logs");
        assertFalse(
            serverLogs.contains(verifier(admin, principal)),
            "Injected SCRAM verifier reached server logs");
      }
    }
  }

  private static CliOutcome runExecutable(Fixture fixture, boolean wrongPassword) throws Exception {
    final String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    final String classpath = System.getProperty("postgresBootstrapMainClasspath");
    assertNotNull(classpath, "Bootstrap CLI test requires production runtimeClasspath");
    final var launch =
        new ProcessBuilder(
            List.of(
                java, "-cp", classpath, "com.simplematch.tools.postgresql.PostgresBootstrapMain"));
    assertEquals(4, launch.command().size(), "Bootstrap must not take application arguments");
    launch.redirectErrorStream(true);
    final var environment = launch.environment();
    environment.put("SIMPLEMATCH_BOOTSTRAP_RUN_ID", fixture.runId.toString());
    environment.put("SIMPLEMATCH_BOOTSTRAP_DATABASE", fixture.database);
    environment.put("SIMPLEMATCH_BOOTSTRAP_SYSTEM_IDENTIFIER", fixture.systemIdentifier);
    environment.put("SIMPLEMATCH_BOOTSTRAP_JDBC_URL", fixture.postgres.getJdbcUrl());
    environment.put("SIMPLEMATCH_BOOTSTRAP_ADMIN_USER", fixture.postgres.getUsername());
    environment.put("SIMPLEMATCH_BOOTSTRAP_ADMIN_PASSWORD", fixture.postgres.getPassword());
    assertTrue(
        launch.command().stream()
            .noneMatch(argument -> argument.contains(fixture.postgres.getPassword())));
    for (var principal : PostgresBootstrap.Principal.values()) {
      environment.put(
          "SIMPLEMATCH_PG_" + principal.name() + "_PASSWORD",
          wrongPassword && principal == PostgresBootstrap.Principal.RISK_RUNTIME
              ? REJECTED_TEST_PASSWORD
              : new String(fixture.passwords.get(principal)));
      assertTrue(
          launch.command().stream()
              .noneMatch(
                  argument -> argument.contains(new String(fixture.passwords.get(principal)))));
    }
    // The exact launch command is deterministic; OS argv observation can race child exit.
    final Process process = launch.start();
    final var outputTask = new FutureTask<byte[]>(() -> process.getInputStream().readAllBytes());
    Thread.ofVirtual().start(outputTask);
    try {
      assertTrue(process.pid() > 0);
      observeBootstrapArguments(process)
          .ifPresent(observed ->
              assertTrue(
                  Arrays.equals(launch.command().subList(1, 4).toArray(String[]::new), observed),
                  "Child OS arguments differ from the checked launch command"));
      if (!process.waitFor(30, TimeUnit.SECONDS)) {
        throw new IllegalStateException("Bootstrap CLI exceeded test execution deadline");
      }
      final String output = new String(outputTask.get(5, TimeUnit.SECONDS), StandardCharsets.UTF_8);
      for (var principal : PostgresBootstrap.Principal.values()) {
        assertFalse(output.contains(new String(fixture.passwords.get(principal))));
      }
      assertFalse(output.contains(REJECTED_TEST_PASSWORD));
      assertFalse(output.contains(fixture.postgres.getPassword()));
      return new CliOutcome(process.exitValue(), output);
    } finally {
      try {
        stopAndReap(process);
      } finally {
        outputTask.cancel(true);
      }
    }
  }

  private static void stopAndReap(Process process) throws InterruptedException {
    if (process.isAlive()) {
      process.destroyForcibly();
    }
    try {
      assertTrue(
          process.waitFor(5, TimeUnit.SECONDS), "Spawned bootstrap process could not be reaped");
    } catch (InterruptedException interrupted) {
      process.destroyForcibly();
      try {
        if (!process.waitFor(5, TimeUnit.SECONDS)) {
          interrupted.addSuppressed(
              new IllegalStateException("Interrupted bootstrap process was not reaped"));
        }
      } catch (InterruptedException secondInterrupt) {
        interrupted.addSuppressed(secondInterrupt);
      } finally {
        Thread.currentThread().interrupt();
      }
      throw interrupted;
    }
  }

  private static Optional<String[]> observeBootstrapArguments(Process process)
      throws InterruptedException {
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
    while (System.nanoTime() < deadline) {
      final var observed = process.info().arguments();
      if (observed.isPresent() && observed.get().length > 0) {
        return observed;
      }
      if (!process.isAlive()) {
        break;
      }
      Thread.sleep(10);
    }
    return Optional.empty();
  }

  private record CliOutcome(int exitCode, String output) {}

  private static void denied(Connection connection, String sql) throws SQLException {
    try (Statement statement = connection.createStatement()) {
      final SQLException rejected = assertThrows(SQLException.class, () -> statement.execute(sql));
      assertEquals("42501", rejected.getSQLState(), "Unexpected SQLSTATE for: " + sql);
    }
  }

  private static long count(Connection connection, String sql) throws SQLException {
    try (var statement = connection.createStatement();
        var rows = statement.executeQuery(sql)) {
      assertTrue(rows.next());
      return rows.getLong(1);
    }
  }

  private static String verifier(Connection admin, PostgresBootstrap.Principal principal)
      throws SQLException {
    try (var query = admin.prepareStatement("SELECT rolpassword FROM pg_authid WHERE rolname=?")) {
      query.setString(1, principal.role());
      try (var rows = query.executeQuery()) {
        assertTrue(rows.next());
        return rows.getString(1);
      }
    }
  }

  private static final class Fixture implements AutoCloseable {
    private final UUID runId = UUID.randomUUID();
    private final String database = "simplematch_run_" + runId.toString().replace("-", "");
    private final EnumMap<PostgresBootstrap.Principal, char[]> passwords =
        new EnumMap<>(PostgresBootstrap.Principal.class);
    private final PostgreSQLContainer postgres;
    private final String systemIdentifier;
    private boolean wrongPassword;

    private Fixture(boolean strictLogging) throws Exception {
      this(strictLogging, true);
    }

    private Fixture(boolean strictLogging, boolean marked) throws Exception {
      postgres =
          new PostgreSQLContainer("postgres:18.4")
              .withDatabaseName(database)
              .withLabel("simplematch.issue", "274")
              .withLabel("simplematch.run", runId.toString())
              .withStartupTimeout(Duration.ofSeconds(90));
      if (strictLogging) {
        postgres.withCommand(
            "postgres",
            "-c",
            "cluster_name=" + database,
            "-c",
            "log_statement=all",
            "-c",
            "log_min_duration_statement=0",
            "-c",
            "log_min_error_statement=error",
            "-c",
            "log_parameter_max_length=-1");
      } else if (marked) {
        postgres.withCommand("postgres", "-c", "cluster_name=" + database);
      }
      postgres.start();
      if (marked) {
        try (var admin = admin();
            var statement = admin.createStatement();
            var rows =
                statement.executeQuery(
                    "SELECT source, setting FROM pg_settings " + "WHERE name='cluster_name'")) {
          assertTrue(rows.next(), "Server run marker absent from pg_settings");
          assertEquals("command line", rows.getString(1), "Run marker source mismatch");
          assertEquals(database, rows.getString(2), "Server run marker mismatch");
        }
      }
      for (var principal : PostgresBootstrap.Principal.values()) {
        passwords.put(principal, ("test-only-" + UUID.randomUUID()).toCharArray());
      }
      final char[] adminPassword = postgres.getPassword().toCharArray();
      try {
        final var injected = new ArrayList<char[]>(passwords.values());
        injected.add(adminPassword);
        ScramVerifier.requireDistinct(injected);
      } finally {
        Arrays.fill(adminPassword, '\0');
      }
      try (var admin = admin();
          var statement = admin.createStatement();
          var rows =
              statement.executeQuery("SELECT system_identifier::text FROM pg_control_system()")) {
        assertTrue(rows.next());
        systemIdentifier = rows.getString(1);
      }
    }

    private Connection admin() throws SQLException {
      return DriverManager.getConnection(
          postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
    }

    private Connection login(PostgresBootstrap.Principal principal) throws SQLException {
      return DriverManager.getConnection(
          postgres.getJdbcUrl(), principal.role(), new String(passwords.get(principal)));
    }

    private void provision(Connection admin) throws SQLException {
      PostgresBootstrap.provision(
          admin,
          new PostgresBootstrap.RunOwnership(runId, database, systemIdentifier),
          principal ->
              wrongPassword && principal == PostgresBootstrap.Principal.RISK_RUNTIME
                  ? "intentional-unmatched-password".toCharArray()
                  : passwords.get(principal).clone());
    }

    @Override
    public void close() {
      try {
        postgres.close();
      } finally {
        passwords.values().forEach(chars -> Arrays.fill(chars, '\0'));
      }
    }
  }
}
