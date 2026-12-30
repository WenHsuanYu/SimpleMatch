package com.simplematch.marketdata.store;

import com.simplematch.tools.postgresql.NativePostgresFixture;
import com.simplematch.tools.postgresql.PostgresPrincipals.Principal;
import com.simplematch.tools.postgresql.PostgresPrincipals.RunOwnership;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.Map;
import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Run-owned PostgreSQL fixture with actual separate Market Data migrator and runtime logins. */
final class MarketDataTestDatabase implements AutoCloseable {
  private final UUID runId = UUID.randomUUID();
  private final String database = "simplematch_run_" + runId.toString().replace("-", "");
  private final PostgreSQLContainer container = new PostgreSQLContainer("postgres:18.4")
      .withDatabaseName(database)
      .withCommand("postgres", "-c", "cluster_name=" + database)
      .withStartupTimeout(Duration.ofSeconds(90))
      .withLabel("simplematch.issue", "282")
      .withLabel("simplematch.run", runId.toString());
  private final EnumMap<Principal, char[]> passwords = new EnumMap<>(Principal.class);
  private final String systemIdentifier;

  MarketDataTestDatabase() throws Exception {
    try {
      for (Principal principal : Principal.values()) {
        passwords.put(principal, ("test-282-" + UUID.randomUUID()).toCharArray());
      }
      NativePostgresFixture.prepare(container, passwords);
      container.start();
      try (var administrator = connectAdministrator()) {
        systemIdentifier =
            JdbcClient.create(new SingleConnectionDataSource(administrator, true))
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

  Connection connectAdministrator() throws SQLException {
    return DriverManager.getConnection(container.getJdbcUrl(),
        container.getUsername(), container.getPassword());
  }

  Connection connect(Principal principal) throws SQLException {
    return DriverManager.getConnection(container.getJdbcUrl(), principal.role(),
        new String(passwords.get(principal)));
  }

  Map<String, Object> connectionProperties(Principal principal) {
    return Map.of("spring.datasource.url", container.getJdbcUrl(),
        "spring.datasource.username", principal.role(),
        "spring.datasource.password", new String(passwords.get(principal)));
  }

  HikariDataSource openMigratedRuntimePool() {
    install();
    final var config = new HikariConfig();
    config.setJdbcUrl(container.getJdbcUrl());
    config.setUsername(Principal.MARKET_DATA_RUNTIME.role());
    config.setPassword(new String(passwords.get(Principal.MARKET_DATA_RUNTIME)));
    config.setSchema("market_data");
    config.setConnectionTimeout(2_000);
    return new HikariDataSource(config);
  }

  void install() {
    final var flyway = Flyway.configure().dataSource(migratorSource())
        .schemas("market_data").createSchemas(false)
        .locations("classpath:db/migration/market-data-service")
        .load();
    flyway.migrate();
  }

  private DriverManagerDataSource migratorSource() {
    return new DriverManagerDataSource(
        container.getJdbcUrl(),
        Principal.MARKET_DATA_MIGRATOR.role(),
        new String(passwords.get(Principal.MARKET_DATA_MIGRATOR)));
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
