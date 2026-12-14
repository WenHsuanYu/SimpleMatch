package com.simplematch.tools.dependencies;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.simplematch.tools.postgresql.NativePostgresFixture;
import com.simplematch.tools.postgresql.PostgresPrincipals.Principal;
import com.simplematch.tools.postgresql.PostgresPrincipals.RunOwnership;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.time.Duration;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.Map;
import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.CoreErrorCode;
import org.flywaydb.core.api.FlywayException;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Verifies configured service migrations and core constraints against disposable PostgreSQL. */
class PostgresIntegrationTest {
  @TempDir private Path directory;

  @AutoClose
  private static final PostgreSQLContainer POSTGRES =
      new PostgreSQLContainer("postgres:18.4")
          .withLabel("simplematch.test", "s2-postgres")
          .withStartupTimeout(Duration.ofSeconds(90));

  @Test
  void configuredOwnersMigrateValidateAndEnforceConstraints() throws Exception {
    final var owners = FlywayOwners.configurations();
    assertTrue(!owners.isEmpty(), "No Flyway owners were configured");
    POSTGRES.start();
    final DriverManagerDataSource source = new DriverManagerDataSource();
    source.setUrl(POSTGRES.getJdbcUrl());
    source.setUsername(POSTGRES.getUsername());
    source.setPassword(POSTGRES.getPassword());
    try (var connection = source.getConnection()) {
      // Gradle does not order independent tasks by their command-line position.
      // Validate the installed schemas in a separate invocation after migration.
      FlywayTaskProbe.run(POSTGRES, directory, "flywayMigrateAll");
      FlywayTaskProbe.run(POSTGRES, directory, "flywayValidateAll");
      for (String owner : owners.keySet()) {
        assertTrue(FlywayOwners.connect(owner, source).info().applied().length > 0, owner);
        PostgresContracts.tables(connection, owner);
        PostgresContracts.plans(connection, owner);
      }
      PostgresContracts.constraints(connection);
      verifyCurrentChecksum(connection, source);
    }
  }

  private static void verifyCurrentChecksum(Connection connection, DriverManagerDataSource source)
      throws Exception {
    final var change =
        """
        UPDATE risk_service.flyway_schema_history SET checksum = checksum # 1
        WHERE version = '1' AND success
        """;
    try (var statement = connection.createStatement()) {
      assertEquals(1, statement.executeUpdate(change));
      try {
        final var invalid = FlywayOwners.connect("risk-service", source).validateWithResult();
        assertFalse(invalid.validationSuccessful);
        assertEquals(1, invalid.invalidMigrations.size());
        assertEquals(CoreErrorCode.CHECKSUM_MISMATCH,
            invalid.invalidMigrations.getFirst().errorDetails.errorCode);
      } finally {
        assertEquals(1, statement.executeUpdate(change));
      }
      FlywayOwners.connect("risk-service", source).validate();
    }
  }

  @Test
  void nativeProvisioningRejectsForeignIdentityAndRollsBackPartialAuthority() throws Exception {
    final UUID runId = UUID.randomUUID();
    final String database = "simplematch_run_" + runId.toString().replace("-", "");
    final var passwords = new EnumMap<Principal, char[]>(Principal.class);
    for (Principal principal : Principal.values()) {
      passwords.put(principal, UUID.randomUUID().toString().toCharArray());
    }
    try (var postgres = new PostgreSQLContainer("postgres:18.4")
        .withDatabaseName(database)
        .withCommand("postgres", "-c", "cluster_name=" + database, "-c", "wal_level=logical")
        .withLabel("simplematch.test", "s2-native-authority")
        .withStartupTimeout(Duration.ofSeconds(90))) {
      NativePostgresFixture.prepare(postgres, passwords);
      postgres.start();
      try (var admin = DriverManager.getConnection(
          postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword())) {
        final String systemIdentifier;
        try (var statement = admin.createStatement();
            var rows = statement.executeQuery(
                "SELECT system_identifier::text FROM pg_control_system()")) {
          assertTrue(rows.next());
          systemIdentifier = rows.getString(1);
        }
        final var ownership = new RunOwnership(runId, database, systemIdentifier);
        final var foreign = new RunOwnership(runId, database, "00000000000000000000");
        assertThrows(IllegalStateException.class,
            () -> NativePostgresFixture.run(postgres, foreign, "bootstrap.sql"));
        assertUninitialized(admin);

        // Omit the last login credential after all preceding role DDL has executed.
        final var partial = postgres.execInContainer(
            "env", "-u", "SIMPLEMATCH_PG_ACCOUNT_CDC_PASSWORD",
            "psql", "-X", "-q", "--no-password", "-U", postgres.getUsername(), "-d", database,
            "-v", "ON_ERROR_STOP=1", "--single-transaction",
            "-v", "run_id=" + runId, "-v", "database=" + database,
            "-v", "system_identifier=" + systemIdentifier,
            "--file=/tmp/simplematch-sql/bootstrap.sql");
        assertNotEquals(0, partial.getExitCode());
        assertUninitialized(admin);
        NativePostgresFixture.run(postgres, ownership, "bootstrap.sql");
        NativePostgresFixture.run(postgres, ownership, "bootstrap.sql");
        verifyMigrationAuthority(postgres, ownership, admin, passwords);
        verifyPublicationRollback(postgres, ownership, admin);
      }
    } finally {
      passwords.values().forEach(password -> Arrays.fill(password, '\0'));
    }
  }

  private static void assertUninitialized(Connection admin) throws Exception {
    assertTrue(PostgresContracts.bool(admin,
        "SELECT count(*) = 1 FROM pg_roles WHERE left(rolname, 3) <> 'pg_'"));
    assertTrue(PostgresContracts.bool(admin,
        "SELECT to_regnamespace('risk_service') IS NULL "
            + "AND to_regnamespace('simplematch_bootstrap') IS NULL"));
  }

  /** The real deployment callbacks must reject before creating a schema history table. */
  private static void verifyMigrationAuthority(PostgreSQLContainer postgres,
      RunOwnership ownership, Connection admin, Map<Principal, char[]> passwords) throws Exception {
    final var root = FlywayOwners.root();
    final var risk = root.resolve("services/risk-service/src/main/resources/db");
    final var owner = Principal.RISK_MIGRATOR;
    final var migration = Flyway.configure()
        .schemas(owner.schema()).defaultSchema(owner.schema()).createSchemas(false)
        .validateOnMigrate(true).baselineOnMigrate(false).cleanDisabled(true)
        .locations("filesystem:" + risk.resolve("migration/risk-service"),
            "filesystem:" + risk.resolve("authorization/risk-service"),
            "filesystem:" + root.resolve("deploy/docker/flyway-common"),
            "filesystem:" + root.resolve("deploy/docker/flyway-local"))
        .placeholders(Map.of("database", ownership.database(),
            "systemidentifier", ownership.systemIdentifier()));
    final var wrongRole = migration.dataSource(postgres.getJdbcUrl(),
        postgres.getUsername(), postgres.getPassword()).load();
    assertTrue(assertThrows(FlywayException.class, wrongRole::migrate).getMessage()
        .contains("Flyway requires the dedicated schema migrator"));
    assertUntouchedRiskSchema(admin);
    final var restricted = migration.dataSource(postgres.getJdbcUrl(),
        owner.role(), new String(passwords.get(owner)));
    final var wrongTarget = restricted.placeholders(Map.of("database", ownership.database(),
        "systemidentifier", "00000000000000000000")).load();
    assertTrue(assertThrows(FlywayException.class, wrongTarget::migrate).getMessage()
        .contains("Flyway target is not the owned Local PostgreSQL instance"));
    assertUntouchedRiskSchema(admin);
    final var valid = restricted.placeholders(Map.of("database", ownership.database(),
        "systemidentifier", ownership.systemIdentifier())).load();
    valid.migrate();
    valid.validate();
    assertTrue(PostgresContracts.bool(admin,
        "SELECT count(*) = 1 FROM risk_service.flyway_schema_history "
            + "WHERE version='1' AND success"));
  }

  private static void assertUntouchedRiskSchema(Connection admin) throws Exception {
    assertTrue(PostgresContracts.bool(admin,
        "SELECT to_regclass('risk_service.flyway_schema_history') IS NULL "
            + "AND to_regclass('risk_service.outbox') IS NULL"));
  }

  private static void verifyPublicationRollback(
      PostgreSQLContainer postgres, RunOwnership ownership,
      Connection admin) throws Exception {
    try (var statement = admin.createStatement()) {
      statement.execute(
          """
          SET ROLE account_service_migrator;
          CREATE VIEW account_service.outbox AS SELECT 1::bigint AS id;
          RESET ROLE;
          """);
      // GRANT and the first publication succeed; publishing the second relation fails.
      assertThrows(IllegalStateException.class,
          () -> NativePostgresFixture.run(postgres, ownership, "publications.sql"));
      assertTrue(PostgresContracts.bool(admin, "SELECT count(*) = 0 FROM pg_publication"));
      assertFalse(PostgresContracts.bool(admin,
          "SELECT has_table_privilege('risk_service_cdc', 'risk_service.outbox', 'SELECT')"));
      statement.execute(
          """
          SET ROLE account_service_migrator;
          DROP VIEW account_service.outbox;
          CREATE TABLE account_service.outbox (id bigint);
          RESET ROLE;
          """);
      NativePostgresFixture.run(postgres, ownership, "publications.sql");
      NativePostgresFixture.verifyCdcLogin(postgres, ownership, Principal.RISK_CDC);
      NativePostgresFixture.verifyCdcLogin(postgres, ownership, Principal.ACCOUNT_CDC);
    }
  }
}
