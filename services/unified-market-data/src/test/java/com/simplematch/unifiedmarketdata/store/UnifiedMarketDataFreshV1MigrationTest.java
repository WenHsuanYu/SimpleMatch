package com.simplematch.unifiedmarketdata.store;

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

/** Verifies the independent Unified Market Data business schema on a fresh PostgreSQL install. */
class UnifiedMarketDataFreshV1MigrationTest {
  private JdbcTemplate jdbc;
  private Flyway flyway;

  @BeforeEach
  void setUp() {
    final DriverManagerDataSource dataSource = PostgresTestDatabase.create("unified-market-data");
    jdbc = new JdbcTemplate(dataSource);
    // In deployment the non-privileged Flyway migrator receives a bootstrap-owned schema.
    jdbc.execute("CREATE SCHEMA unified_market_data");
    flyway = Flyway.configure()
        .dataSource(dataSource)
        .schemas("unified_market_data")
        .defaultSchema("unified_market_data")
        .locations("classpath:db/migration/unified-market-data")
        .createSchemas(false)
        .baselineOnMigrate(false)
        .cleanDisabled(true)
        .load();
    flyway.migrate();
  }

  @Test
  void freshV1CreatesOnlySourceBackedTablesAndIndependentHistory() {
    assertThat(jdbc.queryForList(
        """
        SELECT table_name
        FROM information_schema.tables
        WHERE table_schema = 'unified_market_data' AND table_type = 'BASE TABLE'
        ORDER BY table_name
        """, String.class))
        .containsExactly(
            "flyway_schema_history",
            "unified_generation",
            "unified_instrument_latest",
            "unified_order_book_entries",
            "unified_partition_progress",
            "unified_source_inbox");
    assertThat(flyway.migrate().migrationsExecuted).isZero();
    assertThat(jdbc.queryForObject(
        "SELECT count(*) FROM unified_market_data.flyway_schema_history", Integer.class))
        .isEqualTo(1);
  }

  @Test
  void partitionBoundsAndSha256IdentityLengthsAreEnforced() {
    final UUID generation = UUID.randomUUID();
    jdbc.update(
        """
        INSERT INTO unified_market_data.unified_generation (
          singleton, generation_id, trading_session_id, artifact_day,
          artifact_sha256, matching_image_digest, commands_topic_id, events_topic_id,
          open_barriers_sha256, routing_algorithm_version, created_at_unix_ms)
        VALUES (TRUE, ?, 'session', DATE '2026-12-01',
          ?, 'sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb',
          ?, ?, ?, 'routing-v1', 100)
        """,
        generation, "a".repeat(64), org.apache.kafka.common.Uuid.randomUuid().toString(),
        org.apache.kafka.common.Uuid.randomUuid().toString(), new byte[32]);
    for (int partition = 0; partition < 5; partition++) {
      jdbc.update(
          """
          INSERT INTO unified_market_data.unified_partition_progress (
            partition_id, expected_next_offset, prefix_sha256, source_provenance_sha256,
            generation_id, updated_at_unix_ms)
          VALUES (?, 1, ?, ?, ?, 100)
          """,
          partition, new byte[32], new byte[32], generation);
    }
    assertThat(jdbc.queryForObject(
        "SELECT count(*) FROM unified_market_data.unified_partition_progress", Integer.class))
        .isEqualTo(5);
    assertThatThrownBy(() -> jdbc.update(
        """
        INSERT INTO unified_market_data.unified_partition_progress (
          partition_id, expected_next_offset, prefix_sha256, source_provenance_sha256,
          generation_id, updated_at_unix_ms)
        VALUES (5, 1, ?, ?, ?, 100)
        """,
        new byte[32], new byte[32], generation))
        .isInstanceOf(DataIntegrityViolationException.class);
    assertThatThrownBy(() -> jdbc.update(
        """
        INSERT INTO unified_market_data.unified_source_inbox (
          partition_id, offset_value, event_id, payload_sha256,
          source_input_offset, generation_id, received_at_unix_ms)
        VALUES (0, 0, ?, ?, 0, ?, 100)
        """,
        new byte[31], new byte[32], generation))
        .isInstanceOf(DataIntegrityViolationException.class);
  }
}
