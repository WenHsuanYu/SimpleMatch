package com.simplematch.marketdata.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.config.testsupport.PostgresTestDatabase;
import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

/** Verifies the independent Market Data business schema on a fresh PostgreSQL install. */
class MarketDataFreshV1MigrationTest {
  private JdbcTemplate jdbc;

  @BeforeEach
  void setUp() {
    final DriverManagerDataSource dataSource = PostgresTestDatabase.create("market-data-service");
    jdbc = new JdbcTemplate(dataSource);
    Flyway.configure()
        .dataSource(dataSource)
        .schemas("market_data")
        .defaultSchema("market_data")
        .locations("classpath:db/migration/market-data-service")
        .createSchemas(false)
        .load().migrate();
  }

  @Test
  void partitionBoundsAndSha256IdentityLengthsAreEnforced() {
    final UUID generation = UUID.randomUUID();
    jdbc.update(
        """
        INSERT INTO market_data.market_data_generation (
          singleton, generation_id, trading_session_id, artifact_day,
          artifact_sha256, matching_image_digest, commands_topic_id, events_topic_id,
          open_barriers_sha256, routing_algorithm_version, partition_count, created_at_unix_ms)
        VALUES (TRUE, ?, 'session', DATE '2026-12-01',
          ?, 'sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb',
          ?, ?, ?, 'routing-v1', 15, 100)
        """,
        generation, "a".repeat(64), org.apache.kafka.common.Uuid.randomUuid().toString(),
        org.apache.kafka.common.Uuid.randomUuid().toString(), new byte[32]);
    for (int partition = 0; partition < 15; partition++) {
      jdbc.update(
          """
          INSERT INTO market_data.market_data_partition_progress (
            partition_id, expected_next_offset, prefix_sha256, source_provenance_sha256,
            generation_id, updated_at_unix_ms)
          VALUES (?, 1, ?, ?, ?, 100)
          """,
          partition, new byte[32], new byte[32], generation);
    }
    assertThat(jdbc.queryForObject(
        "SELECT count(*) FROM market_data.market_data_partition_progress", Integer.class))
        .isEqualTo(15);
    assertThatThrownBy(() -> jdbc.update(
        """
        INSERT INTO market_data.market_data_partition_progress (
          partition_id, expected_next_offset, prefix_sha256, source_provenance_sha256,
          generation_id, updated_at_unix_ms)
        VALUES (15, 1, ?, ?, ?, 100)
        """,
        new byte[32], new byte[32], generation))
        .isInstanceOf(DataIntegrityViolationException.class);
    assertThatThrownBy(() -> jdbc.update(
        """
        INSERT INTO market_data.market_data_source_inbox (
          partition_id, offset_value, event_id, payload_sha256,
          source_input_offset, generation_id, received_at_unix_ms)
        VALUES (0, 0, ?, ?, 0, ?, 100)
        """,
        new byte[31], new byte[32], generation))
        .isInstanceOf(DataIntegrityViolationException.class);
  }
}
