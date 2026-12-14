package com.simplematch.unifiedmarketdata.store;

import static org.assertj.core.api.Assertions.assertThat;

import com.simplematch.tools.postgresql.NativePostgresFixture;
import com.simplematch.tools.postgresql.PostgresPrincipals.Principal;
import com.simplematch.tools.postgresql.PostgresPrincipals.RunOwnership;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Run-owned PostgreSQL fixture with actual separate Unified migrator and runtime logins. */
final class UnifiedMarketDataTestDatabase implements AutoCloseable {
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

  UnifiedMarketDataTestDatabase() throws Exception {
    try {
      for (Principal principal : Principal.values()) {
        passwords.put(principal, ("test-282-" + UUID.randomUUID()).toCharArray());
      }
      NativePostgresFixture.prepare(container, passwords);
      container.start();
      try (var administrator = connectAdministrator();
          var sql = administrator.createStatement();
          var rows = sql.executeQuery("SELECT system_identifier::text FROM pg_control_system()")) {
        if (!rows.next()) {
          throw new AssertionError("Expected a PostgreSQL result row");
        }
        systemIdentifier = rows.getString(1);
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

  RunOwnership ownership() {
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

  String uriDsn(Principal principal) {
    return container.getJdbcUrl().replace("jdbc:postgresql://", "postgresql://"
        + principal.role() + ":" + new String(passwords.get(principal)) + "@");
  }

  String jdbcDsn(Principal principal) {
    final var url = container.getJdbcUrl();
    return url + (url.contains("?") ? "&" : "?") + "user=" + principal.role()
        + "&password=" + new String(passwords.get(principal));
  }

  HikariDataSource openMigratedRuntimePool(String dsn) throws SQLException {
    assertThat(install()).isEqualTo(1);
    return UnifiedMarketDataApplication.openRuntimeDatabase(dsn);
  }

  int install() {
    final var flyway = Flyway.configure().dataSource(migratorSource())
        .schemas("unified_market_data").createSchemas(false)
        .locations("classpath:db/migration/unified-market-data")
        .callbackLocations("classpath:db/authorization/unified-market-data").load();
    final int count = flyway.migrate().migrationsExecuted;
    flyway.validate();
    return count;
  }

  PGSimpleDataSource migratorSource() {
    final var migrator = new PGSimpleDataSource();
    migrator.setUrl(container.getJdbcUrl());
    migrator.setUser(Principal.UNIFIED_MIGRATOR.role());
    migrator.setPassword(new String(passwords.get(Principal.UNIFIED_MIGRATOR)));
    return migrator;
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
