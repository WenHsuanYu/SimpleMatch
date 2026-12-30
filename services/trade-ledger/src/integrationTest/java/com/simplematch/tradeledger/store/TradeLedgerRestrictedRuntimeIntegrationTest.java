package com.simplematch.tradeledger.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.tools.postgresql.PostgresPrincipals.Principal;
import com.simplematch.tradeledger.support.TradeLedgerTestDatabase;
import java.sql.SQLException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;

/** Authenticates Trade Ledger's current schema and least-privilege runtime policy. */
class TradeLedgerRestrictedRuntimeIntegrationTest {
  @Test
  @Timeout(120)
  void runtimeWritesCurrentFactsButCannotRewriteImmutableFactsOrOwnSchemas() throws Exception {
    try (var fixture = new TradeLedgerTestDatabase();
        var administrator = fixture.administrator();
        var runtime = fixture.connect(Principal.PERSISTENCE_RUNTIME)) {
      fixture.install();

      try (var accountMigrator = fixture.connect(Principal.ACCOUNT_MIGRATOR)) {
        final var accountJdbc =
            new JdbcTemplate(new SingleConnectionDataSource(accountMigrator, true));
        accountJdbc.execute("CREATE TABLE account_service.private_facts (id integer PRIMARY KEY)");
        accountJdbc.execute("INSERT INTO account_service.private_facts VALUES (1)");
      }

      final var runtimeDs = new SingleConnectionDataSource(runtime, true);
      final var runtimeJdbc = new JdbcTemplate(runtimeDs);
      final var runtimeDb = JdbcClient.create(runtimeDs);
      assertThat(runtimeDb.sql(
          "INSERT INTO persistence.matching_event_inbox VALUES "
              + "('persistence-matching-events', decode(repeat('ab', 20), 'hex'), "
              + "decode(repeat('cd', 32), 'hex'), 100)").update()).isEqualTo(1);
      assertThat(runtimeDb.sql(
          "INSERT INTO persistence.trades VALUES "
              + "(decode(repeat('ef',20),'hex'), decode(repeat('ab',20),'hex'), "
              + "DATE '2026-12-01', 'session', 14, 1, 'XTAI', '2330', 10, 100, 1000)").update())
          .isEqualTo(1);
      assertThat(runtimeDb.sql(
          "INSERT INTO persistence.order_fills VALUES "
              + "(decode(repeat('ef',20),'hex'), 1, "
              + "'0198a001-0000-7000-8000-000000000001', "
              + "'0198a001-0000-7000-8000-000000000002', 1, 10, 100, 10, 0)").update())
          .isEqualTo(1);
      assertThat(runtimeDb.sql(
          "INSERT INTO persistence.matching_order_projections VALUES "
              + "('0198a001-0000-7000-8000-000000000001', "
              + "'0198a001-0000-7000-8000-000000000002', "
              + "'XTAI', '2330', 1, 'FILLED', 10, 0, decode(repeat('ab',20),'hex'))").update())
          .isEqualTo(1);
      assertThat(runtimeDb.sql(
          "INSERT INTO persistence.matching_consumer_progress "
              + "(consumer_name,partition_id,last_processed_offset,updated_at_unix_ms,"
              + "source_topic_id) "
              + "VALUES ('persistence-matching-events',14,-1,0,'fixture-topic')").update())
          .isEqualTo(1);
      assertThat(runtimeDb.sql(
          "UPDATE persistence.matching_consumer_progress "
              + "SET last_processed_offset=43, last_event_id=decode(repeat('ab',20),'hex'), "
              + "updated_at_unix_ms=100 WHERE partition_id=14 AND last_processed_offset=-1 "
              + "AND source_topic_id='fixture-topic'").update()).isEqualTo(1);
      assertThat(runtimeDb.sql(
          "INSERT INTO persistence.matching_consumer_quarantines "
              + "(consumer_name,topic,partition_id,offset_value,payload_sha256,"
              + "reason,status,quarantined_at_unix_ms) VALUES "
              + "('persistence-matching-events','matching.events',14,44,"
              + "decode(repeat('cd',32),'hex'),'gap','QUARANTINED',100)").update())
          .isEqualTo(1);
      assertThat(runtimeDb.sql(
          "UPDATE persistence.matching_consumer_quarantines "
              + "SET status='RECOVERED',recovered_at_unix_ms=101 WHERE offset_value=44").update())
          .isEqualTo(1);
      assertDenied(runtimeJdbc, "UPDATE persistence.trades SET price_units=200");
      assertDenied(runtimeJdbc, "DELETE FROM persistence.matching_event_inbox");
      assertDenied(runtimeJdbc, "TRUNCATE persistence.matching_event_inbox");
      assertDenied(runtimeJdbc, "CREATE TABLE persistence.unauthorized (id integer)");
      assertDenied(runtimeJdbc,
          "ALTER TABLE persistence.matching_consumer_progress ADD COLUMN unauthorized integer");
      assertDenied(runtimeJdbc, "SET ROLE persistence_migrator");
      assertDenied(runtimeJdbc, "SELECT * FROM persistence.flyway_schema_history");
      assertDenied(runtimeJdbc, "SELECT * FROM account_service.private_facts");
      assertDenied(runtimeJdbc, "INSERT INTO account_service.private_facts VALUES (2)");

      JdbcClient.create(new SingleConnectionDataSource(administrator, true))
          .sql(
              "SELECT rolsuper, rolcreatedb, rolcreaterole, rolreplication "
                  + "FROM pg_roles WHERE rolname = 'persistence_runtime'")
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
