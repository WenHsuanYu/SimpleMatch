package com.simplematch.tradeledger.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.config.testsupport.PostgresTestDatabase;
import javax.sql.DataSource;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

class TradeLedgerFlywayMigrationTest {
  @DisplayName("active trade facts reject an out-of-range partition")
  @Test
  void constraintsRejectInvalidBusinessValues() {
    final JdbcTemplate jdbcTemplate = new JdbcTemplate(newDataSource());
    migrate(jdbcTemplate.getDataSource());
    jdbcTemplate.update(
        """
        INSERT INTO persistence.trades (
          trade_id, event_id, trading_day, trading_session_id, partition_id, source_input_offset,
          venue_mic, symbol, quantity_shares, price_units, executed_at_unix_ms
        ) VALUES (?, ?, DATE '2026-10-15', 'CONTINUOUS', 14, 1, 'XTAI', '2330', 100, 10000, 1000)
        """,
        new byte[20],
        new byte[20]);
    assertThat(
            jdbcTemplate.queryForObject("SELECT COUNT(*) FROM persistence.trades", Integer.class))
        .isEqualTo(1);
    assertThatThrownBy(
            () -> jdbcTemplate.update("UPDATE persistence.trades SET partition_id = 15"))
        .isInstanceOf(DataIntegrityViolationException.class);
    assertThatThrownBy(
            () -> jdbcTemplate.update("UPDATE persistence.trades SET executed_at_unix_ms = -1"))
        .isInstanceOf(DataIntegrityViolationException.class);
  }

  @DisplayName("quarantine status and recovery timestamp must describe the same lifecycle")
  @Test
  void constraintsRejectInconsistentQuarantineRecovery() {
    final JdbcTemplate jdbcTemplate = new JdbcTemplate(newDataSource());
    migrate(jdbcTemplate.getDataSource());
    jdbcTemplate.update(
        """
        INSERT INTO persistence.matching_consumer_quarantines (
          consumer_name, topic, partition_id, offset_value, payload_sha256, reason,
          status, quarantined_at_unix_ms
        ) VALUES ('persistence', 'matching.events.v1', 0, 1, ?, 'invalid event', 'QUARANTINED', 10)
        """,
        new byte[32]);
    assertThatThrownBy(() ->
            jdbcTemplate.update(
                "UPDATE persistence.matching_consumer_quarantines SET status = 'RECOVERED'"))
        .isInstanceOf(DataIntegrityViolationException.class);
    assertThatThrownBy(() ->
            jdbcTemplate.update(
                "UPDATE persistence.matching_consumer_quarantines SET recovered_at_unix_ms = 11"))
        .isInstanceOf(DataIntegrityViolationException.class);
    jdbcTemplate.update(
        "UPDATE persistence.matching_consumer_quarantines SET status = "
            + "'RECOVERED', recovered_at_unix_ms = 11");
  }

  private DriverManagerDataSource newDataSource() {
    return PostgresTestDatabase.create("trade-ledger");
  }

  private void migrate(DataSource dataSource) {
    Flyway.configure()
        .dataSource(dataSource)
        .schemas("persistence")
        .defaultSchema("persistence")
        .locations("classpath:db/migration/trade-ledger")
        .load()
        .migrate();
  }

}
