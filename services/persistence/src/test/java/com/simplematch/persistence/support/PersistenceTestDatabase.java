package com.simplematch.persistence.support;

import com.simplematch.tools.postgresql.PersistenceRuntimeGrants;
import com.simplematch.tools.postgresql.PostgresBootstrap;
import com.simplematch.tools.postgresql.PostgresBootstrap.Principal;
import com.simplematch.tools.postgresql.PostgresBootstrap.RunOwnership;
import com.simplematch.tools.postgresql.PostgresMigration;
import com.simplematch.tools.postgresql.PostgresMigration.Owner;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.UUID;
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
      postgres.start();
      for (Principal principal : Principal.values()) {
        passwords.put(principal, ("test-279-" + UUID.randomUUID()).toCharArray());
      }
      try (var admin = administrator();
          var statement = admin.createStatement();
          var result = statement.executeQuery(
              "SELECT system_identifier::text FROM pg_control_system()")) {
        if (!result.next()) {
          throw new IllegalStateException("Missing run-owned PostgreSQL system identity");
        }
        ownership = new RunOwnership(runId, database, result.getString(1));
        PostgresBootstrap.provision(admin, ownership,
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
    try (var admin = administrator(); var runtime = connect(Principal.PERSISTENCE_RUNTIME)) {
      return PostgresMigration.install(admin, ownership, source(Principal.PERSISTENCE_MIGRATOR),
          runtime, Owner.PERSISTENCE, "classpath:db/migration/persistence",
          PersistenceRuntimeGrants.current());
    }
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
