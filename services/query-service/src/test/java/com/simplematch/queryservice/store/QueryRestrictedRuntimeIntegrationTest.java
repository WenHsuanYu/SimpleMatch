package com.simplematch.queryservice.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.queryservice.runtime.NoopQueryReadCache;
import com.simplematch.queryservice.runtime.QueryProjectionRebuildService;
import com.simplematch.tools.postgresql.PostgresBootstrap.Principal;
import com.simplematch.tools.postgresql.PostgresMigration.Owner;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/** Tests the real fresh Query schema as non-owner migrator and restricted Runtime. */
class QueryRestrictedRuntimeIntegrationTest {
  private static final Owner OWNER = Owner.QUERY;

  @Test
  @Timeout(120)
  void runtimeCanMaintainCurrentModelsButCannotOwnOrAlterSchema() throws Exception {
    try (var fixture = new QueryRuntimeTestDatabase();
        var administrator = fixture.administrator();
        var runtime = fixture.login(Principal.QUERY_RUNTIME)) {
      assertThat(fixture.install()).isEqualTo(2);
      assertThat(fixture.install()).isZero();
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
            "INSERT INTO query_service.projection_checkpoint (source_topic, partition_id, "
                + "last_processed_offset, recovery_state, updated_at_unix_ms) VALUES "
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
        assertDenied(
            statement, "ALTER TABLE query_service.order_read_model ADD COLUMN illegal integer");
        assertDenied(statement, "TRUNCATE query_service.projection_inbox");
        assertDenied(statement, "UPDATE query_service.projection_inbox SET offset_value=1");
        assertDenied(statement, "SELECT * FROM query_service.flyway_schema_history");
        assertDenied(statement, "SET ROLE query_service_migrator");
        assertDenied(statement, "SELECT * FROM account_service.owned_data");
        assertDenied(statement, "INSERT INTO account_service.owned_data VALUES (2)");
      }

      final var dataSource = fixture.source(Principal.QUERY_RUNTIME);
      final var jdbc = new JdbcTemplate(dataSource);
      new QueryProjectionRebuildService(new JdbcQueryProjectionStore(jdbc),
          new TransactionTemplate(new DataSourceTransactionManager(dataSource)),
          new NoopQueryReadCache()).resetForReplay();
      for (String table : List.of("projection_inbox", "projection_checkpoint",
          "order_read_model", "execution_read_model", "account_summary_read_model",
          "active_market_reference")) {
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM query_service." + table, Long.class))
            .as("reset %s", table).isZero();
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

  private static void assertDenied(Statement statement, String sql) {
    assertThatThrownBy(() -> statement.execute(sql))
        .isInstanceOf(SQLException.class)
        .extracting(error -> ((SQLException) error).getSQLState())
        .isEqualTo("42501");
  }
}
