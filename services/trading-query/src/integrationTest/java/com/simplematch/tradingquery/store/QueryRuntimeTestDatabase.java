package com.simplematch.tradingquery.store;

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
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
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
      for (Principal principal : Principal.values()) {
        passwords.put(principal, ("test-280-" + UUID.randomUUID()).toCharArray());
      }
      NativePostgresFixture.prepare(container, passwords);
      container.start();
      try (var admin = administrator()) {
        systemIdentifier =
            JdbcClient.create(new SingleConnectionDataSource(admin, true))
                .sql("SELECT system_identifier::text FROM pg_control_system()")
                .query(String.class)
                .single();
        NativePostgresFixture.run(container, ownership(), "bootstrap.sql");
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

  void install() throws SQLException {
    final var flyway = Flyway.configure().dataSource(source(Principal.QUERY_MIGRATOR))
        .schemas("query_service").createSchemas(false)
        .locations("classpath:db/migration/trading-query")
        .load();
    flyway.migrate();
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
