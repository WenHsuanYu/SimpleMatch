package com.simplematch.persistence.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.persistence.support.PersistenceTestDatabase;
import com.simplematch.tools.postgresql.PostgresBootstrap.Principal;
import com.simplematch.tools.postgresql.PostgresMigration.Owner;
import java.sql.SQLException;
import java.sql.Statement;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Authenticates Persistence's current V1 schema and least-privilege runtime policy. */
class PersistenceRestrictedRuntimeIntegrationTest {
  @Test
  @Timeout(120)
  void runtimeWritesCurrentFactsButCannotRewriteImmutableFactsOrOwnSchemas() throws Exception {
    try (var fixture = new PersistenceTestDatabase();
        var administrator = fixture.administrator();
        var runtime = fixture.connect(Principal.PERSISTENCE_RUNTIME)) {
      assertThat(fixture.install()).isEqualTo(2);
      assertThat(fixture.install()).isZero();
      assertThat(Owner.PERSISTENCE.schema()).isEqualTo("persistence");

      try (var accountMigrator = fixture.connect(Principal.ACCOUNT_MIGRATOR);
          var statement = accountMigrator.createStatement()) {
        statement.execute("CREATE TABLE account_service.private_facts (id integer PRIMARY KEY)");
        statement.execute("INSERT INTO account_service.private_facts VALUES (1)");
      }

      try (var statement = runtime.createStatement()) {
        assertThat(statement.executeUpdate(
            "INSERT INTO persistence.matching_event_inbox VALUES "
                + "('persistence-matching-events', decode(repeat('ab', 32), 'hex'), "
                + "decode(repeat('cd', 32), 'hex'), 100)")).isEqualTo(1);
        assertThat(statement.executeUpdate(
            "INSERT INTO persistence.trades VALUES "
                + "(decode(repeat('ef',32),'hex'), decode(repeat('ab',32),'hex'), "
                + "DATE '2026-12-01', 'session', 0, 1, 'XTAI', '2330', 10, 100)"))
            .isEqualTo(1);
        assertThat(statement.executeUpdate(
            "INSERT INTO persistence.order_fills VALUES "
                + "(decode(repeat('ef',32),'hex'), 1, "
                + "'0198a001-0000-7000-8000-000000000001', "
                + "'0198a001-0000-7000-8000-000000000002', 1, 10, 100, 10, 0)"))
            .isEqualTo(1);
        assertThat(statement.executeUpdate(
            "INSERT INTO persistence.matching_order_projections VALUES "
                + "('0198a001-0000-7000-8000-000000000001', "
                + "'0198a001-0000-7000-8000-000000000002', "
                + "'XTAI', '2330', 1, 'FILLED', 10, 0, decode(repeat('ab',32),'hex'))"))
            .isEqualTo(1);
        assertThat(statement.executeUpdate(
            "INSERT INTO persistence.matching_consumer_progress "
                + "(consumer_name,partition_id,last_processed_offset,updated_at_unix_ms) "
                + "VALUES ('persistence-matching-events',0,42,100)"))
            .isEqualTo(1);
        assertThat(statement.executeUpdate(
            "UPDATE persistence.matching_consumer_progress "
                + "SET last_processed_offset = 43 WHERE partition_id=0")).isEqualTo(1);
        assertThat(statement.executeUpdate(
            "INSERT INTO persistence.matching_consumer_quarantines "
                + "(consumer_name,topic,partition_id,offset_value,payload_sha256,"
                + "reason,status,quarantined_at_unix_ms) VALUES "
                + "('persistence-matching-events','matching.events',0,44,"
                + "decode(repeat('cd',32),'hex'),'gap','QUARANTINED',100)"))
            .isEqualTo(1);
        assertThat(statement.executeUpdate(
            "UPDATE persistence.matching_consumer_quarantines "
                + "SET status='RECOVERED',recovered_at_unix_ms=101 WHERE offset_value=44"))
            .isEqualTo(1);
        assertDenied(statement, "UPDATE persistence.trades SET price_units=200");
        assertDenied(statement, "DELETE FROM persistence.matching_event_inbox");
        assertDenied(statement, "TRUNCATE persistence.matching_event_inbox");
        assertDenied(statement, "CREATE TABLE persistence.unauthorized (id integer)");
        assertDenied(statement,
            "ALTER TABLE persistence.matching_consumer_progress ADD COLUMN unauthorized integer");
        assertDenied(statement, "SET ROLE persistence_migrator");
        assertDenied(statement, "SELECT * FROM persistence.flyway_schema_history");
        assertDenied(statement, "SELECT * FROM account_service.private_facts");
        assertDenied(statement, "INSERT INTO account_service.private_facts VALUES (2)");
      }

      try (var statement = administrator.createStatement();
          var result = statement.executeQuery(
              "SELECT rolsuper, rolcreatedb, rolcreaterole, rolreplication "
                  + "FROM pg_roles WHERE rolname = 'persistence_runtime'")) {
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
