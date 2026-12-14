package com.simplematch.queryservice.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.SQLException;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

/** PostgreSQL contracts of a brand-new Query installation. */
class QueryFreshV1DatabaseContractTest {
  @Test
  void freshInstallCreatesCurrentSchemaAndValidatesWithoutReapplyingAnyMigration() {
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
        """, String.class)).containsExactly("1", "2");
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
