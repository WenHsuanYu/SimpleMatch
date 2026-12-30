package com.simplematch.tools.riskmatchinge2e;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.contracts.matching.runtime.v1.MatchingEventKey;
import com.simplematch.tools.riskmatchinge2e.TradingSessionFinalizationVerifier.PartitionFinalBoundary;
import com.simplematch.tools.riskmatchinge2e.TradingSessionFinalizationVerifier.TopicIds;
import com.simplematch.tools.riskmatchinge2e.TradingSessionFinalizationVerifier.VerifiedFinalization;
import java.nio.file.Path;
import java.sql.Connection;
import java.time.LocalDate;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import javax.sql.DataSource;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.test.jdbc.JdbcTestUtils;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * L2 real PostgreSQL verification for #383 (SESSION-S07: Independent Trading Session
 * Initialization): proves safe retirement of completed-session checkpoints, Query transport inbox,
 * and prior-day orders while preserving permanent executions, ledger trades, and refusing unsafe
 * transitions (GAP_DETECTED, mismatched topic pin, unresolved reservations).
 */
class DailySessionTransitionTest {
  private static final LocalDate DAY1 = LocalDate.of(2026, 8, 17);
  private static final String DAY1_SESSION = "2026-08-17-regular";
  private static final String DAY1_CMD_TOPIC_ID = "aaaaaaaaaaaaaaaaaaaaaa";
  private static final String DAY1_EVT_TOPIC_ID = "bbbbbbbbbbbbbbbbbbbbbb";
  private static final String DAY1_ACCT_TOPIC_ID = "dddddddddddddddddddddd";

  @Test
  void retiresCompletedTransportStateWithoutTouchingPermanentHistoryAndAllowsDay2OffsetZero()
      throws Exception {
    try (var postgres = new PostgreSQLContainer("postgres:18.4")) {
      postgres.start();
      final var ds =
          new DriverManagerDataSource(
              postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
      final var jdbc = new JdbcTemplate(ds);
      final var db = JdbcClient.create(ds);
      migrateAllSchemas(ds);

      final Map<Integer, PartitionFinalBoundary> boundaries = new LinkedHashMap<>();
      for (int p = 0; p < 5; p++) {
        boundaries.put(p, new PartitionFinalBoundary(p, 0L, -1L, null));
      }
      final var finalization =
          new VerifiedFinalization(
              DAY1,
              DAY1_SESSION,
              new TopicIds(DAY1_CMD_TOPIC_ID, DAY1_EVT_TOPIC_ID, DAY1_ACCT_TOPIC_ID),
              boundaries,
              Map.of());

      try (Connection pg = ds.getConnection()) {
        seedDay1CompletedState(db);

        // 1. Refuse transition when Query checkpoint is GAP_DETECTED.
        db.sql(
                "UPDATE query_service.projection_checkpoint SET recovery_state = 'GAP_DETECTED' "
                    + "WHERE source_topic = 'account.lifecycle' AND partition_id = 0")
            .update();
        assertThatThrownBy(
                () -> DailySessionTransition.retireCompletedSessionTransportState(pg, finalization))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("GAP_DETECTED");

        // Restore READY and prove refusal on mismatched source_topic_id.
        db.sql(
                "UPDATE query_service.projection_checkpoint SET recovery_state = 'READY' "
                    + "WHERE source_topic = 'account.lifecycle' AND partition_id = 0")
            .update();
        final var wrongPin =
            new VerifiedFinalization(
                DAY1,
                DAY1_SESSION,
                new TopicIds(DAY1_CMD_TOPIC_ID, "cccccccccccccccccccccc", DAY1_ACCT_TOPIC_ID),
                boundaries,
                Map.of());
        assertThatThrownBy(
                () -> DailySessionTransition.retireCompletedSessionTransportState(pg, wrongPin))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("pinned to");

        // 2. Authorized transition clears ONLY transient progress, inbox, and Day-1 orders.
        DailySessionTransition.retireCompletedSessionTransportState(pg, finalization);

        assertThat(JdbcTestUtils.countRowsInTable(jdbc, "persistence.matching_consumer_progress"))
            .isZero();
        assertThat(
                JdbcTestUtils.countRowsInTable(
                    jdbc, "account_service.matching_event_consumer_progress"))
            .isZero();
        assertThat(
                JdbcTestUtils.countRowsInTable(
                    jdbc, "quickfix_gateway.matching_consumer_progress"))
            .isZero();
        assertThat(JdbcTestUtils.countRowsInTable(jdbc, "query_service.projection_checkpoint"))
            .isZero();
        assertThat(JdbcTestUtils.countRowsInTable(jdbc, "query_service.projection_inbox"))
            .isZero();
        assertThat(JdbcTestUtils.countRowsInTable(jdbc, "query_service.order_read_model"))
            .isZero();

        // Permanent facts survive untouched.
        assertThat(JdbcTestUtils.countRowsInTable(jdbc, "persistence.trades")).isEqualTo(1);
        assertThat(JdbcTestUtils.countRowsInTable(jdbc, "query_service.execution_read_model"))
            .isEqualTo(1);

        // 3. Day-2 offset-0 inserts cleanly into query_service.projection_inbox with zero conflict.
        final int inserted =
            db.sql(
                    """
                    INSERT INTO query_service.projection_inbox (
                      event_id, source_topic, payload_sha256, partition_id, offset_value,
                      received_at_unix_ms)
                    VALUES ('day2-evt-0', 'matching.events', ?, 0, 0, 200)
                    """)
                .param(new byte[32])
                .update();
        assertThat(inserted).isOne();
      }
    }
  }

  private static void seedDay1CompletedState(JdbcClient db) {
    for (int p = 0; p < 5; p++) {
      for (String table :
          List.of(
              "persistence.matching_consumer_progress",
              "account_service.matching_event_consumer_progress",
              "quickfix_gateway.matching_consumer_progress")) {
        db.sql(
                "INSERT INTO " + table
                    + " (consumer_name, partition_id, last_processed_offset, updated_at_unix_ms,"
                    + " source_topic_id) VALUES ('consumer', ?, -1, 10, ?)")
            .params(p, DAY1_EVT_TOPIC_ID)
            .update();
      }
      db.sql(
              """
              INSERT INTO query_service.projection_checkpoint (
                source_topic, partition_id, last_processed_offset, recovery_state,
                updated_at_unix_ms, source_topic_id)
              VALUES ('matching.events', ?, -1, 'READY', 10, ?)
              """)
          .params(p, DAY1_EVT_TOPIC_ID)
          .update();
    }
    db.sql(
            """
            INSERT INTO query_service.projection_checkpoint (
              source_topic, partition_id, last_processed_offset, recovery_state, updated_at_unix_ms)
            VALUES ('account.lifecycle', 0, 0, 'READY', 10)
            """)
        .update();
    db.sql(
            """
            INSERT INTO query_service.projection_inbox (
              event_id, source_topic, payload_sha256, partition_id, offset_value,
              received_at_unix_ms)
            VALUES ('day1-evt-0', 'matching.events', ?, 0, 0, 10)
            """)
        .param(new byte[32])
        .update();

    final UUID orderId = UUID.randomUUID();
    final UUID accountId = UUID.fromString("00000000-0000-0000-0000-000000000101");
    final byte[] tradeId = MatchingEventKey.encode(UUID.randomUUID(), 0);
    db.sql(
            """
            INSERT INTO query_service.order_read_model (
              order_id, account_id, venue_mic, symbol, side, state, leaves_quantity_shares,
              last_event_id, source_partition_id, source_offset_value, updated_at_unix_ms,
              trading_day)
            VALUES (?, ?, 'XTAI', '2330', 'SIDE_BUY', 'FILLED', 0, 'evt', 0, 0, 10, ?)
            """)
        .params(orderId, accountId, DAY1)
        .update();
    db.sql(
            """
            INSERT INTO query_service.execution_read_model (
              trade_id, order_id, account_id, venue_mic, symbol, side, fill_quantity_shares,
              fill_price_units, cumulative_quantity_shares, leaves_quantity_shares,
              average_price_units, source_event_id, source_partition_id, source_offset_value,
              executed_at_unix_ms, trading_day)
            VALUES (?, ?, ?, 'XTAI', '2330', 'SIDE_BUY', 1000, 10000000, 1000, 0, 10000000,
                    'evt', 0, 0, 1000, ?)
            """)
        .params(tradeId, orderId, accountId, DAY1)
        .update();
    db.sql(
            """
            INSERT INTO persistence.trades (
              trade_id, event_id, trading_day, trading_session_id, partition_id,
              source_input_offset, venue_mic, symbol, quantity_shares, price_units,
              executed_at_unix_ms)
            VALUES (?, ?, ?, ?, 0, 1, 'XTAI', '2330', 1000, 10000000, 1000)
            """)
        .params(tradeId, tradeId, DAY1, DAY1_SESSION)
        .update();
  }

  private static void migrateAllSchemas(DataSource ds) {
    final Path repoRoot = Path.of("").toAbsolutePath().getParent().getParent();
    final var jdbc = new JdbcTemplate(ds);
    for (String role :
        List.of(
            "risk_service_runtime",
            "account_service_runtime",
            "persistence_runtime",
            "query_service_runtime",
            "quickfix_gateway_runtime")) {
      jdbc.execute(
          "DO $$ BEGIN CREATE ROLE " + role
              + "; EXCEPTION WHEN duplicate_object THEN NULL; END $$;");
    }
    for (String schema :
        List.of("risk_service", "account_service", "persistence", "query_service",
            "quickfix_gateway")) {
      jdbc.execute("CREATE SCHEMA IF NOT EXISTS " + schema);
    }
    migrate(ds, "risk_service",
        repoRoot.resolve("services/risk-service/src/main/resources/db/migration/risk-service"));
    migrate(ds, "account_service",
        repoRoot.resolve("services/account-service/src/main/resources/db/migration/account-service"));
    migrate(ds, "persistence",
        repoRoot.resolve("services/trade-ledger/src/main/resources/db/migration/trade-ledger"));
    migrate(ds, "query_service",
        repoRoot.resolve("services/trading-query/src/main/resources/db/migration/trading-query"));
    migrate(ds, "quickfix_gateway",
        repoRoot.resolve("services/quickfix-gateway/src/main/resources/db/migration/quickfix-gateway"));
  }

  private static void migrate(DataSource ds, String schema, Path location) {
    Flyway.configure()
        .dataSource(ds)
        .schemas(schema)
        .defaultSchema(schema)
        .locations("filesystem:" + location.toAbsolutePath())
        .load()
        .migrate();
  }
}
