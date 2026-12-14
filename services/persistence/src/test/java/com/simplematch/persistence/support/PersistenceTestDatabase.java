package com.simplematch.persistence.support;

import com.simplematch.tools.postgresql.NativePostgresFixture;
import com.simplematch.tools.postgresql.PostgresPrincipals.Principal;
import com.simplematch.tools.postgresql.PostgresPrincipals.RunOwnership;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Owns a disposable PostgreSQL database and its authenticated service principals. */
public final class PersistenceTestDatabase implements AutoCloseable {
  private final UUID runId = UUID.randomUUID();
  private final String database = "simplematch_run_" + runId.toString().replace("-", "");
  private final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:18.4")
      .withDatabaseName(database)
      .withLabel("simplematch.issue", "279")
      .withLabel("simplematch.run", runId.toString())
      .withCommand("postgres", "-c", "cluster_name=" + database)
      .withStartupTimeout(Duration.ofSeconds(90));
  private final EnumMap<Principal, char[]> passwords = new EnumMap<>(Principal.class);
  private final RunOwnership ownership;

  /** Starts and bootstraps the isolated database; cleans up if provisioning fails. */
  public PersistenceTestDatabase() throws Exception {
    try {
      for (Principal principal : Principal.values()) {
        passwords.put(principal, ("test-279-" + UUID.randomUUID()).toCharArray());
      }
      NativePostgresFixture.prepare(postgres, passwords);
      postgres.start();
      try (var admin = administrator();
          var statement = admin.createStatement();
          var result = statement.executeQuery(
              "SELECT system_identifier::text FROM pg_control_system()")) {
        if (!result.next()) {
          throw new IllegalStateException("Missing run-owned PostgreSQL system identity");
        }
        ownership = new RunOwnership(runId, database, result.getString(1));
        NativePostgresFixture.run(postgres, ownership, "bootstrap.sql");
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

  /** Opens the run-owned bootstrap connection for test-only administration. */
  public Connection administrator() throws SQLException {
    return DriverManager.getConnection(postgres.getJdbcUrl(),
        postgres.getUsername(), postgres.getPassword());
  }

  /** Opens an authenticated connection as the requested provisioned principal. */
  public Connection connect(Principal principal) throws SQLException {
    return source(principal).getConnection();
  }

  /** Supplies an authenticated data source with the principal's schema selected. */
  public DriverManagerDataSource source(Principal principal) {
    final var source = new DriverManagerDataSource(postgres.getJdbcUrl(), principal.role(),
        new String(passwords.get(principal)));
    source.setSchema(principal.schema());
    return source;
  }

  /** Installs or validates the fresh V1 and shared Runtime grants as the dedicated owner. */
  public int install() throws SQLException {
    final var flyway = Flyway.configure().dataSource(source(Principal.PERSISTENCE_MIGRATOR))
        .schemas("persistence").createSchemas(false)
        .locations("classpath:db/migration/persistence")
        .callbackLocations("classpath:db/authorization/persistence").load();
    final int count = flyway.migrate().migrationsExecuted;
    flyway.validate();
    return count;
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
