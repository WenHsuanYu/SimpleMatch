package com.simplematch.queryservice.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.tools.postgresql.PostgresBootstrap;
import com.simplematch.tools.postgresql.PostgresBootstrap.Principal;
import com.simplematch.tools.postgresql.PostgresBootstrap.RunOwnership;
import com.simplematch.tools.postgresql.PostgresMigration;
import com.simplematch.tools.postgresql.PostgresMigration.Owner;
import com.simplematch.tools.postgresql.PostgresMigration.TablePrivilege;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Tests the real fresh Query V1 as non-owner migrator and restricted Runtime. */
class QueryRestrictedRuntimeIntegrationTest {
  private static final Owner OWNER = Owner.QUERY;

  @Test
  @Timeout(120)
  void runtimeCanMaintainCurrentModelsButCannotOwnOrAlterSchema() throws Exception {
    try (var fixture = new IsolatedQueryDatabase();
        var administrator = fixture.administrator();
        var runtime = fixture.login(Principal.QUERY_RUNTIME)) {
      assertThat(fixture.install(administrator, runtime)).isEqualTo(1);
      assertThat(fixture.install(administrator, runtime)).isZero();
      assertThat(OWNER.schema()).isEqualTo("query_service");
      assertThat(OWNER.runtimeRole()).isEqualTo("query_service_runtime");

      try (var accountOwner = fixture.login(Principal.ACCOUNT_MIGRATOR);
          var statement = accountOwner.createStatement()) {
        statement.execute("CREATE TABLE account_service.owned_data (id integer PRIMARY KEY)");
        statement.execute("INSERT INTO account_service.owned_data VALUES (1)");
      }

      try (var statement = runtime.createStatement()) {
        assertThat(statement.executeUpdate(
            "INSERT INTO query_service.projection_inbox VALUES "
                + "('event', 'matching.events', decode(repeat('ab', 32), 'hex'), 0, 0, 1)"))
            .isEqualTo(1);
        assertThat(statement.executeUpdate(
            "INSERT INTO query_service.projection_checkpoint VALUES "
                + "('matching.events', 0, 0, 'READY', 1)"))
            .isEqualTo(1);
        assertThat(statement.executeUpdate(
            "INSERT INTO query_service.active_market_reference VALUES "
                + "('2026-10-15', 'artifact', 'XTAI', '2330', "
                + "'TW_EQ', 100, 90, 110, 0, 1)"))
            .isEqualTo(1);
        assertThat(statement.executeUpdate(
            "UPDATE query_service.active_market_reference "
                + "SET reference_price_units = 101 WHERE symbol = '2330'"))
            .isEqualTo(1);
        assertThat(statement.executeUpdate(
            "INSERT INTO query_service.order_read_model VALUES "
                + "('0198a001-0000-7000-8000-000000000002', "
                + "'0198a001-0000-7000-8000-000000000003', "
                + "'XTAI', '2330', 'SIDE_BUY', 'RESTING', 10, 'event', 0, 0, 1)"))
            .isEqualTo(1);
        assertThat(statement.executeUpdate(
            "INSERT INTO query_service.execution_read_model VALUES "
                + "('0198a001-0000-7000-8000-000000000004', "
                + "'0198a001-0000-7000-8000-000000000002', "
                + "'0198a001-0000-7000-8000-000000000003', "
                + "'XTAI', '2330', 'SIDE_BUY', 1, 100, 1, 9, 100, 'event', 0, 0, 1)"))
            .isEqualTo(1);
        assertThat(statement.executeUpdate(
            "INSERT INTO query_service.account_summary_read_model VALUES "
                + "('0198a001-0000-7000-8000-000000000003', "
                + "'ACCOUNT_LIFECYCLE_STATE_RESERVED', 100, 1, 'OK', '', 'event', 1)"))
            .isEqualTo(1);
        assertDenied(statement, "CREATE TABLE query_service.illegal (id integer)");
        assertDenied(statement, "ALTER TABLE query_service.order_read_model ADD COLUMN illegal integer");
        assertDenied(statement, "TRUNCATE query_service.projection_inbox");
        assertDenied(statement, "SELECT * FROM query_service.flyway_schema_history");
        assertDenied(statement, "SET ROLE query_service_migrator");
        assertDenied(statement, "SELECT * FROM account_service.owned_data");
        assertDenied(statement, "INSERT INTO account_service.owned_data VALUES (2)");
      }

      new JdbcQueryProjectionStore(new JdbcTemplate(
          new SingleConnectionDataSource(runtime, true))).resetForReplay();
      try (var statement = runtime.createStatement();
          var result = statement.executeQuery(
              "SELECT COUNT(*) FROM query_service.projection_inbox")) {
        assertThat(result.next()).isTrue();
        assertThat(result.getInt(1)).isZero();
      }
      try (var statement = administrator.createStatement();
          var result = statement.executeQuery(
              "SELECT rolsuper, rolcreatedb, rolcreaterole, rolreplication "
                  + "FROM pg_roles WHERE rolname = 'query_service_runtime'")) {
        assertThat(result.next()).isTrue();
        for (int column = 1; column <= 4; column++) {
          assertThat(result.getBoolean(column)).isFalse();
        }
      }
    }
  }

  private static void assertDenied(java.sql.Statement statement, String sql) {
    assertThatThrownBy(() -> statement.execute(sql))
        .isInstanceOf(SQLException.class)
        .extracting(error -> ((SQLException) error).getSQLState())
        .isEqualTo("42501");
  }

  private static PostgresMigration.Policy runtimePolicy() {
    return new PostgresMigration.Policy(
        List.of(
            grant("projection_inbox", TablePrivilege.SELECT, TablePrivilege.INSERT,
                TablePrivilege.DELETE),
            grant("projection_checkpoint", TablePrivilege.SELECT, TablePrivilege.INSERT,
                TablePrivilege.UPDATE, TablePrivilege.DELETE),
            grant("order_read_model", TablePrivilege.SELECT, TablePrivilege.INSERT,
                TablePrivilege.UPDATE, TablePrivilege.DELETE),
            grant("execution_read_model", TablePrivilege.SELECT, TablePrivilege.INSERT,
                TablePrivilege.UPDATE, TablePrivilege.DELETE),
            grant("account_summary_read_model", TablePrivilege.SELECT, TablePrivilege.INSERT,
                TablePrivilege.UPDATE, TablePrivilege.DELETE),
            grant("active_market_reference", TablePrivilege.SELECT, TablePrivilege.INSERT,
                TablePrivilege.UPDATE, TablePrivilege.DELETE)),
        List.of(), List.of());
  }

  private static PostgresMigration.TableGrant grant(
      String name, TablePrivilege first, TablePrivilege... rest) {
    final Set<TablePrivilege> permissions = java.util.EnumSet.of(first, rest);
    return new PostgresMigration.TableGrant(name, permissions);
  }

  private static final class IsolatedQueryDatabase implements AutoCloseable {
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

    private IsolatedQueryDatabase() throws Exception {
      try {
        container.start();
        for (Principal principal : Principal.values()) {
          passwords.put(principal, ("test-280-" + UUID.randomUUID()).toCharArray());
        }
        try (var admin = administrator();
            var statement = admin.createStatement();
            var result = statement.executeQuery(
                "SELECT system_identifier::text FROM pg_control_system()")) {
          assertThat(result.next()).isTrue();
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

    private Connection administrator() throws SQLException {
      return DriverManager.getConnection(container.getJdbcUrl(),
          container.getUsername(), container.getPassword());
    }

    private Connection login(Principal principal) throws SQLException {
      return DriverManager.getConnection(container.getJdbcUrl(), principal.role(),
          new String(passwords.get(principal)));
    }

    private int install(Connection administrator, Connection runtime) throws SQLException {
      final var migrator = new DriverManagerDataSource();
      migrator.setDriverClassName("org.postgresql.Driver");
      migrator.setUrl(container.getJdbcUrl());
      migrator.setUsername(Principal.QUERY_MIGRATOR.role());
      migrator.setPassword(new String(passwords.get(Principal.QUERY_MIGRATOR)));
      return PostgresMigration.install(administrator, ownership(), migrator, runtime, OWNER,
          "classpath:db/migration/query-service", runtimePolicy());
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
}
