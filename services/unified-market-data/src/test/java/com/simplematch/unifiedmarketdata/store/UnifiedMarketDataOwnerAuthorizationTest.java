package com.simplematch.unifiedmarketdata.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.tools.postgresql.PostgresBootstrap.Principal;
import com.simplematch.tools.postgresql.PostgresMigration.Owner;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.UUID;
import org.apache.kafka.common.Uuid;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Authenticates the dedicated Unified Flyway and Runtime principals against the real V1. */
class UnifiedMarketDataOwnerAuthorizationTest {
  private static final Owner OWNER = Owner.UNIFIED;
  private static final String SCHEMA = "unified_market_data";

  @Test
  @Timeout(120)
  void runtimeCannotRewriteVerifiedKafkaSourceIdentity() throws Exception {
    try (var fixture = new UnifiedMarketDataTestDatabase();
        var administrator = fixture.connectAdministrator();
        var runtime = fixture.connect(Principal.UNIFIED_RUNTIME)) {
      assertThat(fixture.install(administrator, runtime)).isEqualTo(1);
      assertThatThrownBy(() -> UnifiedMarketDataApplication.requireRuntimePrincipal(administrator))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("dedicated non-migrator runtime principal");
      UnifiedMarketDataApplication.requireRuntimePrincipal(runtime);
      // Preserve the driver's existing URL-query precedence over URI userinfo.
      // These credentials are generated exclusively for this disposable fixture.
      final var mixedDsn = fixture.jdbcDsn(Principal.UNIFIED_RUNTIME)
          .replace("jdbc:postgresql://", "postgresql://wrong-user:wrong-password@");
      try (var pool = UnifiedMarketDataApplication.openRuntimeDatabase(mixedDsn);
          var pooled = pool.getConnection();
          var direct = pool.getDataSource().getConnection()) {
        UnifiedMarketDataApplication.requireRuntimePrincipal(pooled);
        UnifiedMarketDataApplication.requireRuntimePrincipal(direct);
        assertThat(pooled.getCatalog()).isEqualTo(runtime.getCatalog());
        assertThat(direct.getCatalog()).isEqualTo(runtime.getCatalog());
        assertThat(pooled.getSchema()).isEqualTo(SCHEMA);
      }
      final var generation = new JdbcUnifiedSourceLedger.Generation(
          UUID.randomUUID(), "2026-12-01-regular", LocalDate.of(2026, 12, 1),
          "a".repeat(64), "stable-least-loaded-v1");
      runtime.setAutoCommit(false);
      try {
        new JdbcUnifiedSourceLedger().pinVerifiedGeneration(runtime, new VerifiedSourceBoundary(
            generation, "sha256:" + "b".repeat(64), new long[5],
            Uuid.randomUuid(),
            Uuid.randomUuid(), new byte[32]));
        runtime.commit();
      } catch (SQLException | RuntimeException failure) {
        runtime.rollback();
        throw failure;
      }
      runtime.setAutoCommit(true);
      try (var sql = runtime.createStatement()) {
        assertDenied(sql, "UPDATE unified_market_data.unified_generation "
            + "SET commands_topic_id='AAAAAAAAAAAAAAAAAAAAAA'");
        assertDenied(sql, "UPDATE unified_market_data.unified_generation "
            + "SET events_topic_id='AAAAAAAAAAAAAAAAAAAAAA'");
        assertDenied(sql, "UPDATE unified_market_data.unified_generation "
            + "SET open_barriers_sha256=decode(repeat('ff', 32), 'hex')");
      }
    }
  }

  @Test
  @Timeout(120)
  void restrictedRuntimeSerializesCrossPartitionDuplicateEventIds() throws Exception {
    try (var fixture = new UnifiedMarketDataTestDatabase();
        var administrator = fixture.connectAdministrator();
        var first = fixture.connect(Principal.UNIFIED_RUNTIME);
        var second = fixture.connect(Principal.UNIFIED_RUNTIME)) {
      assertThat(fixture.install(administrator, first)).isEqualTo(1);
      final var ledger = new JdbcUnifiedSourceLedger();
      final var generation = new JdbcUnifiedSourceLedger.Generation(
          UUID.randomUUID(), "2026-12-01-regular", LocalDate.of(2026, 12, 1),
          "a".repeat(64), "stable-least-loaded-v1");
      first.setAutoCommit(false);
      second.setAutoCommit(false);
      try {
        ledger.pinVerifiedGeneration(first, new VerifiedSourceBoundary(
            generation, "sha256:" + "b".repeat(64), new long[5],
            Uuid.randomUuid(),
            Uuid.randomUuid(), new byte[32]));
        first.commit();
        // Defensive ledger-level collision: transport validation prohibits this wire
        // identity across partitions, but PG must still serialize its business dedup.
        final byte[] eventId = new byte[32];
        final byte[] payload = new byte[32];
        Arrays.fill(eventId, (byte) 7);
        Arrays.fill(payload, (byte) 9);
        final var one = new JdbcUnifiedSourceLedger.SourceRecord(
            generation, 0, 0, eventId, payload, 17, 100);
        final var two = new JdbcUnifiedSourceLedger.SourceRecord(
            generation, 1, 0, eventId, payload, 17, 101);
        assertThat(ledger.append(first, one))
            .isEqualTo(JdbcUnifiedSourceLedger.Outcome.APPENDED);
        try (var sql = second.createStatement()) {
          sql.execute("SET LOCAL lock_timeout = '500ms'");
        }
        assertThatThrownBy(() -> ledger.append(second, two))
            .isInstanceOf(SQLException.class)
            .extracting(error -> ((SQLException) error).getSQLState())
            .isEqualTo("55P03");
        second.rollback();
        first.commit();
        assertThat(ledger.append(second, two))
            .isEqualTo(JdbcUnifiedSourceLedger.Outcome.BUSINESS_REPLAY);
        second.commit();
        assertThat(ledger.checkpoint(first, 0).expectedNextOffset()).isEqualTo(1);
        assertThat(ledger.checkpoint(first, 1).expectedNextOffset()).isEqualTo(1);
        first.commit();
        try (var sql = first.createStatement();
            var rows = sql.executeQuery(
                "SELECT count(*) FROM unified_market_data.unified_source_inbox")) {
          if (!rows.next()) {
            throw new AssertionError("Expected a PostgreSQL result row");
          }
          assertThat(rows.getLong(1)).isEqualTo(2L);
        }
      } catch (SQLException | RuntimeException failure) {
        first.rollback();
        second.rollback();
        throw failure;
      }
    }
  }

  @Test
  @Timeout(120)
  void actualRestrictedRuntimeCanCommitAndVerifySourceLedger() throws Exception {
    try (var fixture = new UnifiedMarketDataTestDatabase();
        var administrator = fixture.connectAdministrator();
        var runtime = fixture.connect(Principal.UNIFIED_RUNTIME)) {
      assertThat(fixture.install(administrator, runtime)).isEqualTo(1);
      runtime.setAutoCommit(false);
      try {
        final var ledger = new JdbcUnifiedSourceLedger();
        final var source = new JdbcUnifiedSourceLedger.SourceRecord(
            new JdbcUnifiedSourceLedger.Generation(
                UUID.randomUUID(), "2026-12-01-regular",
                LocalDate.of(2026, 12, 1),
                "a".repeat(64), "stable-least-loaded-v1"),
            4, 0, new byte[32], new byte[32], 0, 100);
        ledger.pinVerifiedGeneration(runtime, new VerifiedSourceBoundary(
            source.generation(), "sha256:" + "b".repeat(64), new long[5],
            Uuid.randomUuid(),
            Uuid.randomUuid(), new byte[32]));
        assertThat(ledger.append(runtime, source))
            .isEqualTo(JdbcUnifiedSourceLedger.Outcome.APPENDED);
        runtime.commit();
        assertThat(ledger.checkpoint(runtime, 4).expectedNextOffset()).isEqualTo(1);
        assertThat(ledger.append(runtime, source))
            .isEqualTo(JdbcUnifiedSourceLedger.Outcome.PHYSICAL_REPLAY);
        runtime.commit();
      } catch (Exception failure) {
        runtime.rollback();
        throw failure;
      }
      try (var sql = runtime.createStatement();
          var rows = sql.executeQuery(
              "SELECT count(*) FROM unified_market_data.unified_source_inbox")) {
        if (!rows.next()) {
          throw new AssertionError("Expected a PostgreSQL result row");
        }
        assertThat(rows.getLong(1)).isEqualTo(1L);
      }
    }
  }

  @Test
  @Timeout(120)
  void freshUnifiedV1MigratesOnlyAsOwnerAndRuntimeCannotEscalate() throws Exception {
    try (var fixture = new UnifiedMarketDataTestDatabase();
        var administrator = fixture.connectAdministrator();
        var runtime = fixture.connect(Principal.UNIFIED_RUNTIME)) {
      assertThat(fixture.install(administrator, runtime)).isEqualTo(1);
      assertThat(fixture.install(administrator, runtime)).isZero();
      assertThat(OWNER.schema()).isEqualTo(SCHEMA);
      assertThat(OWNER.runtimeRole()).isEqualTo("unified_market_data_runtime");

      try (var accountMigrator = fixture.connect(Principal.ACCOUNT_MIGRATOR);
          var statement = accountMigrator.createStatement()) {
        statement.execute("CREATE TABLE account_service.owner_only (id integer PRIMARY KEY)");
        statement.execute("INSERT INTO account_service.owner_only VALUES (1)");
      }

      final UUID generation = UUID.randomUUID();
      try (var sql = runtime.prepareStatement(
          """
          INSERT INTO unified_market_data.unified_generation (
            singleton, generation_id, trading_session_id, artifact_day,
            artifact_sha256, matching_image_digest, commands_topic_id, events_topic_id,
            open_barriers_sha256, routing_algorithm_version, created_at_unix_ms)
          VALUES (TRUE, ?, 'session', DATE '2026-12-01', ?,
            'sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb',
            ?, ?, ?, 'routing-v1', 100)
          """)) {
        sql.setObject(1, generation);
        sql.setString(2, "a".repeat(64));
        sql.setString(3, Uuid.randomUuid().toString());
        sql.setString(4, Uuid.randomUuid().toString());
        sql.setBytes(5, new byte[32]);
        assertThat(sql.executeUpdate()).isEqualTo(1);
      }

      for (int partition = 0; partition < 5; partition++) {
        try (var sql = runtime.prepareStatement(
            """
            INSERT INTO unified_market_data.unified_partition_progress (
              partition_id, expected_next_offset, prefix_sha256, source_provenance_sha256,
              generation_id, updated_at_unix_ms)
            VALUES (?, 1, ?, ?, ?, 100)
            """)) {
          sql.setInt(1, partition);
          sql.setBytes(2, new byte[32]);
          sql.setBytes(3, new byte[32]);
          sql.setObject(4, generation);
          assertThat(sql.executeUpdate()).isEqualTo(1);
        }
      }
      try (var sql = runtime.prepareStatement(
          """
          INSERT INTO unified_market_data.unified_source_inbox (
            partition_id, offset_value, event_id, payload_sha256,
            source_input_offset, generation_id, received_at_unix_ms)
          VALUES (0, 0, ?, ?, 0, ?, 100)
          """)) {
        sql.setBytes(1, new byte[32]);
        sql.setBytes(2, new byte[32]);
        sql.setObject(3, generation);
        assertThat(sql.executeUpdate()).isEqualTo(1);
      }

      final UUID order = UUID.randomUUID();
      assertWrite(runtime,
          """
          INSERT INTO unified_market_data.unified_order_book_entries (
            order_id, account_id, generation_id, venue_mic, symbol, side, price_units,
            leaves_quantity_shares, last_event_id)
          VALUES (?, ?, ?, 'XTAI', '2330', 'B', 100, 50, ?)
          """, order, UUID.randomUUID(), generation, new byte[32]);
      assertWrite(runtime,
          """
          INSERT INTO unified_market_data.unified_instrument_latest (
            venue_mic, symbol, instrument_sequence, snapshot_payload,
            source_event_id, source_partition_id, source_offset_value,
            generation_id, updated_at_unix_ms)
          VALUES ('XTAI', '2330', 1, ?, ?, 0, 0, ?, 100)
          """, new byte[] {1}, new byte[32], generation);

      assertRuntimeWritesAndDenials(runtime);
      try (var sql = administrator.createStatement();
          var rows = sql.executeQuery(
              """
              SELECT rolreplication, rolcreaterole, rolcreatedb, rolsuper
              FROM pg_roles WHERE rolname='unified_market_data_runtime'
              """)) {
        if (!rows.next()) {
          throw new AssertionError("Expected a PostgreSQL result row");
        }
        for (int index = 1; index <= 4; index++) {
          assertThat(rows.getBoolean(index)).isFalse();
        }
      }
    }
  }

  private static void assertRuntimeWritesAndDenials(Connection runtime) throws SQLException {
    try (var sql = runtime.createStatement()) {
      assertDenied(sql, "UPDATE unified_market_data.unified_generation "
          + "SET created_at_unix_ms=101");
      assertDenied(sql, "DELETE FROM unified_market_data.unified_generation");
      assertThat(sql.executeUpdate(
          """
          UPDATE unified_market_data.unified_partition_progress
          SET updated_at_unix_ms = 101 WHERE partition_id = 0
          """)).isEqualTo(1);
      try (var rows = sql.executeQuery(
          "SELECT count(*) FROM unified_market_data.unified_source_inbox")) {
        if (!rows.next()) {
          throw new AssertionError("Expected a PostgreSQL result row");
        }
        assertThat(rows.getInt(1)).isEqualTo(1);
      }
      assertThat(sql.executeUpdate(
          """
          UPDATE unified_market_data.unified_order_book_entries
          SET leaves_quantity_shares=49
          """)).isEqualTo(1);
      assertThat(sql.executeUpdate(
          """
          UPDATE unified_market_data.unified_instrument_latest
          SET updated_at_unix_ms=101
          """)).isEqualTo(1);
      assertDenied(sql, "DELETE FROM unified_market_data.unified_partition_progress "
          + "WHERE partition_id = 4");
      assertDenied(sql, "UPDATE unified_market_data.unified_source_inbox "
          + "SET received_at_unix_ms=101");
      assertDenied(sql, "TRUNCATE unified_market_data.unified_source_inbox");
      assertDenied(sql, "SELECT * FROM unified_market_data.flyway_schema_history");
      assertDenied(sql, "CREATE TABLE unified_market_data.unauthorized (id integer)");
      assertDenied(sql, "SET ROLE unified_market_data_migrator");
      assertDenied(sql, "SELECT * FROM account_service.owner_only");
      assertThat(sql.executeUpdate(
          "DELETE FROM unified_market_data.unified_order_book_entries")).isEqualTo(1);
      assertThat(sql.executeUpdate(
          "DELETE FROM unified_market_data.unified_instrument_latest")).isEqualTo(1);
      assertDenied(sql, "DELETE FROM unified_market_data.unified_source_inbox");
    }
  }

  private static void assertDenied(Statement sql, String statement) {
    assertThatThrownBy(() -> sql.execute(statement))
        .isInstanceOf(SQLException.class)
        .extracting(error -> ((SQLException) error).getSQLState())
        .isEqualTo("42501");
  }

  private static void assertWrite(Connection runtime, String statement, Object... values)
      throws SQLException {
    try (var sql = runtime.prepareStatement(statement)) {
      for (int index = 0; index < values.length; index++) {
        sql.setObject(index + 1, values[index]);
      }
      assertThat(sql.executeUpdate()).isEqualTo(1);
    }
  }

}
