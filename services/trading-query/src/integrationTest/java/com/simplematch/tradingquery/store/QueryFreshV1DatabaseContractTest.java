package com.simplematch.tradingquery.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.SQLException;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

/** PostgreSQL contracts of a brand-new Query installation. */
class QueryFreshV1DatabaseContractTest {
  @Test
  void currentSchemaUsesCanonicalUuidTypesAndRequiredIndexes() {
    final DriverManagerDataSource dataSource = ProjectionTestDatabase.openIsolated();
    final JdbcTemplate jdbc = new JdbcTemplate(dataSource);

    assertThat(jdbc.queryForList("SELECT column_name FROM information_schema.columns "
        + "WHERE table_schema = 'query_service' AND data_type = 'uuid' "
        + "ORDER BY table_name, column_name", String.class))
        .containsExactly("account_id", "source_event_id", "account_id",
            "account_id", "order_id",
            "account_id", "order_id",
            "account_id");
    assertThat(jdbc.queryForList("SELECT indexname FROM pg_indexes "
        + "WHERE schemaname = 'query_service'", String.class))
        .contains("order_read_model_account_idx", "execution_read_model_order_idx",
            "projection_inbox_position_unique", "account_capacity_read_model_pkey",
            "query_credentials_token_sha256_key");
  }

  @Test
  void mixedSourceInboxAllowsBothIdentitiesButRejectsReusedKafkaPosition() {
    final JdbcTemplate jdbc = new JdbcTemplate(ProjectionTestDatabase.openIsolated());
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
