package com.simplematch.queryservice.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

/** PostgreSQL contracts of a brand-new Query V1 installation. */
class QueryFreshV1DatabaseContractTest {
  @Test
  void freshInstallCreatesOnlyV1AndValidatesWithoutReapplyingAnyMigration() {
    final DriverManagerDataSource dataSource = QueryProjectionTestDatabase.openIsolated();
    final Flyway flyway = Flyway.configure()
        .dataSource(dataSource)
        .schemas("query_service")
        .defaultSchema("query_service")
        .locations("classpath:db/migration/query-service")
        .load();

    final JdbcTemplate jdbc = new JdbcTemplate(dataSource);
    assertThat(jdbc.queryForList(
        """
        SELECT version FROM query_service.flyway_schema_history
        WHERE success AND type = 'SQL'
        ORDER BY installed_rank
        """, String.class)).containsExactly("1");
    flyway.validate();
    assertThat(flyway.migrate().migrationsExecuted).isZero();

    assertThat(jdbc.queryForList("SELECT column_name FROM information_schema.columns "
        + "WHERE table_schema = 'query_service' AND data_type = 'uuid' "
        + "ORDER BY table_name, column_name", String.class))
        .containsExactly("account_id", "account_id", "execution_id", "order_id",
            "account_id", "order_id");
    assertThat(jdbc.queryForList("SELECT indexname FROM pg_indexes "
        + "WHERE schemaname = 'query_service'", String.class))
        .contains("order_read_model_account_idx", "execution_read_model_order_idx",
            "active_market_reference_pkey",
            "active_market_reference_artifact_idx", "active_market_reference_symbol_unique",
            "projection_inbox_position_unique");
  }

  @Test
  void freshV1ReportsStableSqlstatesForInvalidFinalReferenceFacts() {
    final JdbcTemplate jdbc = new JdbcTemplate(QueryProjectionTestDatabase.openIsolated());
    jdbc.update("INSERT INTO query_service.active_market_reference "
            + "(trading_day, artifact_id, venue_mic, symbol, market_rule_id, "
            + "reference_price_units, lower_price_limit_units, upper_price_limit_units, "
            + "routing_partition, updated_at_unix_ms) "
            + "VALUES ('2026-10-15', 'artifact', 'XTAI', '2330', 'TW_EQ', 100, 90, 110, 0, 1)");
    jdbc.update("INSERT INTO query_service.order_read_model VALUES "
        + "('0198a001-0000-7000-8000-000000000002', "
        + "'0198a001-0000-7000-8000-000000000003', "
        + "'XTAI', '2330', 'SIDE_BUY', 'RESTING', 10, 'event', 0, 0, 1)");

    assertSqlstate(jdbc, "UPDATE query_service.active_market_reference "
        + "SET reference_price_units = 90", "23514");
    assertSqlstate(jdbc, "UPDATE query_service.active_market_reference "
        + "SET routing_partition = NULL", "23502");
    assertSqlstate(jdbc, "INSERT INTO query_service.active_market_reference VALUES "
        + "('2026-10-15', 'artifact', 'ROCO', '2330', 'TW_EQ', 100, 90, 110, 0, 1)", "23505");
    assertSqlstate(jdbc, "UPDATE query_service.order_read_model SET order_id = 'bad-uuid'",
        "22P02");
  }

  @Test
  void mixedSourceInboxAllowsBothIdentitiesButRejectsReusedKafkaPosition() {
    final JdbcTemplate jdbc = new JdbcTemplate(QueryProjectionTestDatabase.openIsolated());
    jdbc.update("INSERT INTO query_service.projection_inbox VALUES "
        + "('0198a001-0000-7000-8000-000000000010', 'account.lifecycle', "
        + "decode(repeat('ab', 32), 'hex'), 0, 0, 1)");
    jdbc.update("INSERT INTO query_service.projection_inbox VALUES "
        + "(repeat('cd', 32), 'matching.events', "
        + "decode(repeat('ef', 32), 'hex'), 0, 0, 1)");

    assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM query_service.projection_inbox",
        Integer.class)).isEqualTo(2);
    assertSqlstate(jdbc, "INSERT INTO query_service.projection_inbox VALUES "
        + "('0198a001-0000-7000-8000-000000000011', 'account.lifecycle', "
        + "decode(repeat('ab', 32), 'hex'), 0, 0, 2)", "23505");
  }

  @Test
  void currentJdbcReadPredicatesRemainIndexEligible() throws SQLException {
    final DriverManagerDataSource dataSource = QueryProjectionTestDatabase.openIsolated();
    try (Connection connection = dataSource.getConnection();
         Statement statement = connection.createStatement()) {
      // Empty fresh schemas have no meaningful planner statistics. Forcing index eligibility
      // checks actual JDBC read predicates, not the cost-based plan under production load.
      statement.execute("SET enable_seqscan = off");
      assertThat(explain(statement, "SELECT * FROM query_service.order_read_model "
          + "WHERE order_id = '0198a001-0000-7000-8000-000000000002'"))
          .contains("order_read_model_pkey");
      assertThat(explain(statement, "SELECT * FROM query_service.account_summary_read_model "
          + "WHERE account_id = '0198a001-0000-7000-8000-000000000003'"))
          .contains("account_summary_read_model_pkey");
      assertThat(explain(statement, "SELECT * FROM query_service.active_market_reference "
          + "WHERE trading_day = DATE '2026-10-15' AND venue_mic = 'XTAI' "
          + "AND symbol = '2330'"))
          .contains("Index", "active_market_reference", "trading_day");
      assertThat(explain(statement, "SELECT * FROM query_service.order_read_model "
          + "WHERE account_id = '0198a001-0000-7000-8000-000000000003' "
          + "ORDER BY updated_at_unix_ms"))
          .contains("order_read_model_account_idx");
      assertThat(explain(statement, "SELECT * FROM query_service.execution_read_model "
          + "WHERE order_id = '0198a001-0000-7000-8000-000000000002' "
          + "ORDER BY executed_at_unix_ms, execution_id"))
          .contains("execution_read_model_order_idx");
    }
  }

  private static String explain(Statement statement, String sql) throws SQLException {
    final List<String> lines = new ArrayList<>();
    try (ResultSet result = statement.executeQuery("EXPLAIN (COSTS OFF) " + sql)) {
      while (result.next()) {
        lines.add(result.getString(1));
      }
    }
    return String.join("\n", lines);
  }

  private static void assertSqlstate(JdbcTemplate jdbc, String statement, String sqlstate) {
    assertThatThrownBy(() -> jdbc.execute(statement))
        .isInstanceOf(DataIntegrityViolationException.class)
        .satisfies(error -> {
          Throwable cause = error;
          while (cause.getCause() != null) {
            cause = cause.getCause();
          }
          assertThat(cause).isInstanceOf(SQLException.class);
          assertThat(((SQLException) cause).getSQLState()).isEqualTo(sqlstate);
        });
  }
}
