package com.simplematch.quickfixgateway.support;

import com.simplematch.tools.postgresql.PostgresBootstrap;
import com.simplematch.tools.postgresql.PostgresBootstrap.Principal;
import com.simplematch.tools.postgresql.PostgresBootstrap.RunOwnership;
import com.simplematch.tools.postgresql.PostgresMigration;
import com.simplematch.tools.postgresql.QuickFixRuntimeGrants;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.UUID;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Owns the disposable Gateway database and its authenticated test principals. */
public final class QuickFixGatewayTestDatabase implements AutoCloseable {
  private final UUID runId = UUID.randomUUID();
  private final String database = "simplematch_run_" + runId.toString().replace("-", "");
  private final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:18.4")
      .withDatabaseName(database)
      .withCommand("postgres", "-c", "cluster_name=" + database)
      .withLabel("simplematch.issue", "281")
      .withLabel("simplematch.run", runId.toString())
      .withStartupTimeout(Duration.ofSeconds(90));
  private final EnumMap<Principal, char[]> passwords = new EnumMap<>(Principal.class);
  private final RunOwnership ownership;

  /** Starts and provisions the run-owned database, cleaning up on failure. */
  public QuickFixGatewayTestDatabase() throws Exception {
    try {
      postgres.start();
      for (Principal principal : Principal.values()) {
        passwords.put(principal, UUID.randomUUID().toString().toCharArray());
      }
      try (var admin = administrator(); var statement = admin.createStatement();
          var result = statement.executeQuery(
              "SELECT system_identifier::text FROM pg_control_system()")) {
        if (!result.next()) {
          throw new IllegalStateException("Missing run-owned PostgreSQL identity");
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

  /** Opens the run-owned bootstrap connection for fixture administration. */
  public Connection administrator() throws SQLException {
    return DriverManager.getConnection(postgres.getJdbcUrl(),
        postgres.getUsername(), postgres.getPassword());
  }

  /** Opens an authenticated connection with the principal's schema selected. */
  public Connection login(Principal principal) throws SQLException {
    return source(principal).getConnection();
  }

  /** Supplies a data source authenticated as the specified provisioned principal. */
  public DriverManagerDataSource source(Principal principal) {
    final var source = new DriverManagerDataSource(postgres.getJdbcUrl(), principal.role(),
        new String(passwords.get(principal)));
    source.setSchema(principal.schema());
    return source;
  }

  /** Installs or validates the fresh Gateway V1 and its exact Runtime policy. */
  public int install() throws SQLException {
    try (var admin = administrator(); var runtime = login(Principal.QUICKFIX_RUNTIME)) {
      return PostgresMigration.install(admin, ownership, source(Principal.QUICKFIX_MIGRATOR),
          runtime, PostgresMigration.Owner.QUICKFIX,
          "classpath:db/migration/quickfix-gateway", QuickFixRuntimeGrants.current());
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
