package com.simplematch.unifiedmarketdata.store;

import static org.assertj.core.api.Assertions.assertThat;

import com.simplematch.tools.postgresql.PostgresBootstrap;
import com.simplematch.tools.postgresql.PostgresBootstrap.Principal;
import com.simplematch.tools.postgresql.PostgresBootstrap.RunOwnership;
import com.simplematch.tools.postgresql.PostgresMigration;
import com.simplematch.tools.postgresql.PostgresMigration.Owner;
import com.simplematch.tools.postgresql.UnifiedRuntimeGrants;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.UUID;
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
      container.start();
      for (Principal principal : Principal.values()) {
        passwords.put(principal, ("test-282-" + UUID.randomUUID()).toCharArray());
      }
      try (var administrator = connectAdministrator();
          var sql = administrator.createStatement();
          var rows = sql.executeQuery("SELECT system_identifier::text FROM pg_control_system()")) {
        if (!rows.next()) {
          throw new AssertionError("Expected a PostgreSQL result row");
        }
        systemIdentifier = rows.getString(1);
        PostgresBootstrap.provision(administrator, ownership(),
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
    try (var administrator = connectAdministrator();
        var runtime = connect(Principal.UNIFIED_RUNTIME)) {
      assertThat(install(administrator, runtime)).isEqualTo(1);
    }
    return UnifiedMarketDataApplication.openRuntimeDatabase(dsn);
  }

  int install(Connection administrator, Connection runtime) throws SQLException {
    return PostgresMigration.install(administrator, ownership(), migratorSource(),
        runtime, Owner.UNIFIED, "classpath:db/migration/unified-market-data",
        UnifiedRuntimeGrants.current());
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
