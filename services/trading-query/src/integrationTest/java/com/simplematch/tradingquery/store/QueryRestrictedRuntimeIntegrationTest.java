package com.simplematch.tradingquery.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.tools.postgresql.PostgresPrincipals.Principal;
import java.sql.SQLException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;

/** Tests the real fresh Query schema as non-owner migrator and restricted Runtime. */
class QueryRestrictedRuntimeIntegrationTest {

  @Test
  @Timeout(120)
  void runtimeCanMaintainCurrentModelsButCannotOwnOrAlterSchema() throws Exception {
    try (var fixture = new QueryRuntimeTestDatabase();
        var administrator = fixture.administrator();
        var runtime = fixture.login(Principal.QUERY_RUNTIME)) {
      fixture.install();

      try (var accountOwner = fixture.login(Principal.ACCOUNT_MIGRATOR)) {
        final var accountJdbc =
            new JdbcTemplate(new SingleConnectionDataSource(accountOwner, true));
        accountJdbc.execute("CREATE TABLE account_service.owned_data (id integer PRIMARY KEY)");
        accountJdbc.execute("INSERT INTO account_service.owned_data VALUES (1)");
      }

      final var runtimeDs = new SingleConnectionDataSource(runtime, true);
      final var runtimeJdbc = new JdbcTemplate(runtimeDs);
      final var runtimeDb = JdbcClient.create(runtimeDs);
      assertThat(runtimeDb.sql(
          "INSERT INTO query_service.projection_inbox VALUES "
              + "('event', 'matching.events', decode(repeat('ab', 32), 'hex'), 0, 0, 1)").update())
          .isEqualTo(1);
      assertThat(runtimeDb.sql(
          "INSERT INTO query_service.projection_checkpoint (source_topic, partition_id, "
              + "last_processed_offset, recovery_state, updated_at_unix_ms) VALUES "
              + "('matching.events', 0, 0, 'READY', 1)").update())
          .isEqualTo(1);
      assertThat(runtimeDb.sql(
          "INSERT INTO query_service.order_read_model VALUES "
              + "('0198a001-0000-7000-8000-000000000002', "
              + "'0198a001-0000-7000-8000-000000000003', "
              + "'XTAI', '2330', 'SIDE_BUY', 'RESTING', 10, 'event', 0, 0, 1,"
              + " DATE '2026-08-11')").update())
          .isEqualTo(1);
      assertThat(runtimeDb.sql(
          "INSERT INTO query_service.execution_read_model VALUES "
              + "(decode(repeat('ab', 20), 'hex'), "
              + "'0198a001-0000-7000-8000-000000000002', "
              + "'0198a001-0000-7000-8000-000000000003', "
              + "'XTAI', '2330', 'SIDE_BUY', 1, 100, 1, 9, 100, 'event', 0, 0, 1,"
              + " DATE '2026-08-11')").update())
          .isEqualTo(1);
      assertThat(runtimeDb.sql(
          "INSERT INTO query_service.account_summary_read_model VALUES "
              + "('0198a001-0000-7000-8000-000000000003', "
              + "'ACCOUNT_LIFECYCLE_STATE_RESERVED', 100, 1, 'OK', '', 'event', 1)").update())
          .isEqualTo(1);
      assertThat(runtimeDb.sql(
          "INSERT INTO query_service.account_capacity_read_model VALUES "
              + "('0198a001-0000-7000-8000-000000000003', DATE '2026-08-11', 0, "
              + "10000, 0, 0, 10000, '0198a001-0000-7000-8000-000000000005', "
              + "'account.lifecycle', 0, 1)").update())
          .isEqualTo(1);
      assertThat(runtimeDb.sql(
          "UPDATE query_service.account_capacity_read_model "
              + "SET revision = 1, reserved_notional = 1000, available_notional = 9000").update())
          .isEqualTo(1);
      assertDenied(runtimeJdbc, "CREATE TABLE query_service.illegal (id integer)");
      assertDenied(
          runtimeJdbc, "ALTER TABLE query_service.order_read_model ADD COLUMN illegal integer");
      assertDenied(runtimeJdbc, "TRUNCATE query_service.projection_inbox");
      assertDenied(runtimeJdbc, "UPDATE query_service.projection_inbox SET offset_value=1");
      assertDenied(runtimeJdbc, "UPDATE query_service.execution_read_model SET fill_price_units=1");
      assertDenied(runtimeJdbc, "DELETE FROM query_service.execution_read_model");
      assertDenied(runtimeJdbc, "DELETE FROM query_service.order_read_model");
      assertDenied(runtimeJdbc, "DELETE FROM query_service.account_summary_read_model");
      assertDenied(runtimeJdbc, "DELETE FROM query_service.account_capacity_read_model");
      assertDenied(runtimeJdbc, "DELETE FROM query_service.projection_checkpoint");
      assertDenied(runtimeJdbc, "DELETE FROM query_service.projection_inbox");
      assertDenied(runtimeJdbc, "SELECT * FROM query_service.flyway_schema_history");
      assertDenied(runtimeJdbc, "SET ROLE query_service_migrator");
      assertDenied(runtimeJdbc, "SELECT * FROM account_service.owned_data");
      assertDenied(runtimeJdbc, "INSERT INTO account_service.owned_data VALUES (2)");

      JdbcClient.create(new SingleConnectionDataSource(administrator, true))
          .sql(
              "SELECT rolsuper, rolcreatedb, rolcreaterole, rolreplication "
                  + "FROM pg_roles WHERE rolname = 'query_service_runtime'")
          .query(result -> {
            for (int column = 1; column <= 4; column++) {
              assertThat(result.getBoolean(column)).isFalse();
            }
          });
    }
  }

  private static void assertDenied(JdbcTemplate jdbc, String sql) {
    assertThatThrownBy(() -> jdbc.execute(sql))
        .isInstanceOf(DataAccessException.class)
        .rootCause()
        .isInstanceOf(SQLException.class)
        .extracting(error -> ((SQLException) error).getSQLState())
        .isEqualTo("42501");
  }
}
