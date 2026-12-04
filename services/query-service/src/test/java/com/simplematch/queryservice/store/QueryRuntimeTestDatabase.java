package com.simplematch.queryservice.store;

import com.simplematch.tools.postgresql.PostgresBootstrap;
import com.simplematch.tools.postgresql.PostgresBootstrap.Principal;
import com.simplematch.tools.postgresql.PostgresBootstrap.RunOwnership;
import com.simplematch.tools.postgresql.PostgresMigration;
import com.simplematch.tools.postgresql.PostgresMigration.Owner;
import com.simplematch.tools.postgresql.QueryRuntimeGrants;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.UUID;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Owns one run-owned Query database and the non-owner Runtime test credentials. */
final class QueryRuntimeTestDatabase implements AutoCloseable {
  private final UUID runId = UUID.randomUUID();
  private final String database = "simplematch_run_" + runId.toString().replace("-", "");
  private final PostgreSQLContainer container = new PostgreSQLContainer("postgres:18.4")
      .withDatabaseName(database)
      .withCommand("postgres", "-c", "cluster_name=" + database)
      .withStartupTimeout(Duration.ofSeconds(90))
      .withLabel("simplematch.issue", "280")
      .withLabel("simplematch.run", runId.toString());
  private final EnumMap<Principal, char[]> passwords = new EnumMap<>(Principal.class);
  private final String systemIdentifier;

  QueryRuntimeTestDatabase() throws Exception {
    try {
      container.start();
      for (Principal principal : Principal.values()) {
        passwords.put(principal, ("test-280-" + UUID.randomUUID()).toCharArray());
      }
      try (var admin = administrator();
          var statement = admin.createStatement();
          var result = statement.executeQuery(
              "SELECT system_identifier::text FROM pg_control_system()")) {
        if (!result.next()) {
          throw new IllegalStateException("Missing run-owned PostgreSQL identity");
        }
        systemIdentifier = result.getString(1);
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

  Connection administrator() throws SQLException {
    return DriverManager.getConnection(container.getJdbcUrl(),
        container.getUsername(), container.getPassword());
  }

  Connection login(Principal principal) throws SQLException {
    return source(principal).getConnection();
  }

  DriverManagerDataSource source(Principal principal) {
    final var source = new DriverManagerDataSource(container.getJdbcUrl(), principal.role(),
        new String(passwords.get(principal)));
    source.setSchema(principal.schema());
    return source;
  }

  int install() throws SQLException {
    try (var admin = administrator(); var runtime = login(Principal.QUERY_RUNTIME)) {
      return PostgresMigration.install(
          admin,
          ownership(),
          source(Principal.QUERY_MIGRATOR),
          runtime,
          Owner.QUERY,
          "classpath:db/migration/query-service",
          QueryRuntimeGrants.current());
    }
  }

  @Override
  public void close() {
    try {
      container.close();
    } finally {
      passwords.values().forEach(password -> Arrays.fill(password, '\0'));
    }
  }
}
