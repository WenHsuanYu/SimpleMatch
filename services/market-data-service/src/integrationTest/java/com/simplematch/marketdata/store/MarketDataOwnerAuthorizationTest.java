package com.simplematch.marketdata.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventKey;
import com.simplematch.marketdata.store.JdbcSourceLedger.Generation;
import com.simplematch.proto.v1.ArtifactIdentity;
import com.simplematch.proto.v1.Side;
import com.simplematch.proto.v1.VenueInstrument;
import com.simplematch.proto.v1.matching.MatchingEvent;
import com.simplematch.proto.v1.matching.MatchingEventType;
import com.simplematch.proto.v1.matching.OrderRested;
import com.simplematch.tools.postgresql.PostgresPrincipals.Principal;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.UUID;
import org.apache.kafka.common.Uuid;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;

/** Authenticates the dedicated Market Data Flyway and Runtime principals. */
class MarketDataOwnerAuthorizationTest {
  @Test
  @Timeout(120)
  void runtimeCannotRewriteVerifiedKafkaSourceIdentity() throws Exception {
    try (var fixture = new MarketDataTestDatabase();
        var administrator = fixture.connectAdministrator();
        var runtime = fixture.connect(Principal.MARKET_DATA_RUNTIME)) {
      fixture.install();
      assertThatThrownBy(() -> MarketDataApplication.requireRuntimePrincipal(administrator))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("dedicated non-migrator runtime principal");
      MarketDataApplication.requireRuntimePrincipal(runtime);
      final var generation = new JdbcSourceLedger.Generation(
          UUID.randomUUID(), "2026-12-01-regular", LocalDate.of(2026, 12, 1),
          "a".repeat(64), "stable-least-loaded-v1", 5);
      runtime.setAutoCommit(false);
      try {
        new JdbcSourceLedger().pin(runtime, new VerifiedSourceBoundary(
            generation,
            "sha256:" + "b".repeat(64),
            new VerifiedSourceBoundary.TopicInstances(Uuid.randomUuid(), Uuid.randomUuid()),
            new VerifiedSourceBoundary.OpenBarrierProof(new long[5], new byte[32])));
        runtime.commit();
      } catch (SQLException | RuntimeException failure) {
        runtime.rollback();
        throw failure;
      }
      runtime.setAutoCommit(true);
      final var runtimeJdbc = new JdbcTemplate(new SingleConnectionDataSource(runtime, true));
      assertDenied(runtimeJdbc, "UPDATE market_data.market_data_generation "
          + "SET commands_topic_id='AAAAAAAAAAAAAAAAAAAAAA'");
      assertDenied(runtimeJdbc, "UPDATE market_data.market_data_generation "
          + "SET events_topic_id='AAAAAAAAAAAAAAAAAAAAAA'");
      assertDenied(runtimeJdbc, "UPDATE market_data.market_data_generation "
          + "SET open_barriers_sha256=decode(repeat('ff', 32), 'hex')");
      assertDenied(runtimeJdbc, "UPDATE market_data.market_data_generation SET partition_count=15");
    }
  }

  @Test
  @Timeout(120)
  void restrictedRuntimeSerializesCrossPartitionDuplicateEventIds() throws Exception {
    try (var fixture = new MarketDataTestDatabase();
        var first = fixture.connect(Principal.MARKET_DATA_RUNTIME);
        var second = fixture.connect(Principal.MARKET_DATA_RUNTIME)) {
      fixture.install();
      final var ledger = new JdbcSourceLedger();
      final var generation = new JdbcSourceLedger.Generation(
          UUID.randomUUID(), "2026-12-01-regular", LocalDate.of(2026, 12, 1),
          "a".repeat(64), "stable-least-loaded-v1", 5);
      first.setAutoCommit(false);
      second.setAutoCommit(false);
      try {
        ledger.pin(first, new VerifiedSourceBoundary(
            generation,
            "sha256:" + "b".repeat(64),
            new VerifiedSourceBoundary.TopicInstances(Uuid.randomUuid(), Uuid.randomUuid()),
            new VerifiedSourceBoundary.OpenBarrierProof(new long[5], new byte[32])));
        first.commit();
        // Defensive ledger-level collision: transport validation prohibits this wire
        // identity across partitions, but PG must still serialize its business dedup.
        final byte[] eventId = new byte[20];
        final byte[] payload = new byte[32];
        Arrays.fill(eventId, (byte) 7);
        Arrays.fill(payload, (byte) 9);
        final var fingerprint = new JdbcSourceLedger.EventFingerprint(eventId, payload);
        final var one = new JdbcSourceLedger.SourceRecord(
            generation, new JdbcSourceLedger.PhysicalOffset(0, 0, 17, 100), fingerprint);
        final var two = new JdbcSourceLedger.SourceRecord(
            generation, new JdbcSourceLedger.PhysicalOffset(1, 0, 17, 101), fingerprint);
        assertThat(ledger.append(first, one))
            .isEqualTo(JdbcSourceLedger.Outcome.APPENDED);
        new JdbcTemplate(new SingleConnectionDataSource(second, true))
            .execute("SET LOCAL lock_timeout = '500ms'");
        assertThatThrownBy(() -> ledger.append(second, two))
            .isInstanceOf(DataAccessException.class)
            .rootCause()
            .isInstanceOf(SQLException.class)
            .extracting(error -> ((SQLException) error).getSQLState())
            .isEqualTo("55P03");
        second.rollback();
        first.commit();
        assertThat(ledger.append(second, two))
            .isEqualTo(JdbcSourceLedger.Outcome.BUSINESS_REPLAY);
        second.commit();
        assertThat(ledger.verifyCheckpoint(first, 0).expectedNextOffset()).isEqualTo(1);
        assertThat(ledger.verifyCheckpoint(first, 1).expectedNextOffset()).isEqualTo(1);
        first.commit();
        assertThat(
                JdbcClient.create(new SingleConnectionDataSource(first, true))
                    .sql("SELECT count(*) FROM market_data.market_data_source_inbox")
                    .query(Long.class)
                    .single())
            .isEqualTo(2L);
      } catch (SQLException | RuntimeException failure) {
        first.rollback();
        second.rollback();
        throw failure;
      }
    }
  }

  @Test
  @Timeout(120)
  void restrictedRuntimeCommitsPartitionFourteenAndRecoversCompleteSource() throws Exception {
    try (var fixture = new MarketDataTestDatabase();
        var pool = fixture.openMigratedRuntimePool();
        var runtime = pool.getConnection()) {
      runtime.setAutoCommit(false);
      try {
        final var ledger = new JdbcSourceLedger();
        final var generation = new Generation(UUID.randomUUID(), "2026-12-01-regular",
            LocalDate.of(2026, 12, 1), "a".repeat(64), "stable-least-loaded-v1", 15);
        ledger.pin(runtime, new VerifiedSourceBoundary(
            generation,
            "sha256:" + "b".repeat(64),
            new VerifiedSourceBoundary.TopicInstances(Uuid.randomUuid(), Uuid.randomUuid()),
            new VerifiedSourceBoundary.OpenBarrierProof(new long[15], new byte[32])));
        final var event = partitionFourteenRested(generation);
        final var application = new BookProjectionService();
        final var record = MatchingEventTestHarness.kafkaRecord(14, 0, 100, event);
        final var source = application.validate(record, generation);
        final var appended = application.apply(runtime, source);
        assertThat(appended.outcome()).isEqualTo(JdbcSourceLedger.Outcome.APPENDED);
        assertThat(appended.visibleSnapshot().orElseThrow().sourcePartitionId()).isEqualTo(14);
        runtime.commit();
        assertThat(ledger.verifyCheckpoint(runtime, 14).expectedNextOffset()).isEqualTo(1);
        assertThat(application.apply(runtime, source).outcome())
            .isEqualTo(JdbcSourceLedger.Outcome.PHYSICAL_REPLAY);
        runtime.commit();
        final var manager = new DataSourceTransactionManager(pool);
        final var recovered = JdbcPinnedSourceSnapshot.read(manager, Duration.ofSeconds(15));
        assertThat(recovered.boundary().generation()).isEqualTo(generation);
        assertThat(recovered.checkpoint(14).expectedNextOffset()).isEqualTo(1);
        assertThat(new JdbcBookSnapshotStore(pool, generation).loadCommitted())
            .containsExactly(appended.visibleSnapshot().orElseThrow());
        final var local = new Generation(generation.id(), generation.tradingSessionId(),
            generation.artifactDay(), generation.artifactSha256(),
            generation.routingAlgorithmVersion(), 5);
        assertThatThrownBy(() -> application.validate(record, local))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ledger.verifyCheckpoint(runtime, 15))
            .isInstanceOf(IllegalArgumentException.class);
        runtime.rollback();
        try (var admin = fixture.connectAdministrator()) {
          JdbcClient.create(new SingleConnectionDataSource(admin, true))
              .sql("DELETE FROM market_data.market_data_partition_progress WHERE partition_id=14")
              .update();
        }
        assertThatThrownBy(() -> JdbcPinnedSourceSnapshot.read(manager, Duration.ofSeconds(15)))
            .isInstanceOf(IllegalStateException.class).hasMessageContaining("progress");
      } catch (Exception failure) {
        runtime.rollback();
        throw failure;
      }
      assertThat(
              JdbcClient.create(new SingleConnectionDataSource(runtime, true))
                  .sql("SELECT count(*) FROM market_data.market_data_source_inbox")
                  .query(Long.class)
                  .single())
          .isEqualTo(1L);
    }
  }

  private static MatchingEvent partitionFourteenRested(Generation generation) {
    final UUID command = UUID.randomUUID();
    return MatchingEvent.newBuilder()
        .setSchemaVersion(1)
        .setEventId(ByteString.copyFrom(MatchingEventKey.encode(command, 0)))
        .setTradingSessionId(generation.tradingSessionId()).setPartitionId(14)
        .setSourceCommandId(command.toString()).setSourceInputOffset(73).setOutputIndex(0)
        .setRoutingAlgorithmVersion(generation.routingAlgorithmVersion())
        .setArtifactIdentity(ArtifactIdentity.newBuilder()
            .setTradingDay(generation.artifactDay().toString())
            .setContentSha256(generation.artifactSha256()))
        .setEventType(MatchingEventType.MATCHING_EVENT_TYPE_ORDER_RESTED)
        .setOrderRested(OrderRested.newBuilder()
            .setOrderId(UUID.randomUUID().toString()).setAccountId(UUID.randomUUID().toString())
            .setInstrument(VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2330"))
            .setSide(Side.SIDE_BUY).setRestingPriceUnits(105_000).setLeavesQuantityShares(100))
        .build();
  }

  @Test
  @Timeout(120)
  void freshMarketDataV1MigratesOnlyAsOwnerAndRuntimeCannotEscalate() throws Exception {
    try (var fixture = new MarketDataTestDatabase();
        var administrator = fixture.connectAdministrator();
        var runtime = fixture.connect(Principal.MARKET_DATA_RUNTIME)) {
      fixture.install();

      try (var accountMigrator = fixture.connect(Principal.ACCOUNT_MIGRATOR)) {
        final var migJdbc =
            new JdbcTemplate(new SingleConnectionDataSource(accountMigrator, true));
        migJdbc.execute("CREATE TABLE account_service.owner_only (id integer PRIMARY KEY)");
        migJdbc.execute("INSERT INTO account_service.owner_only VALUES (1)");
      }

      final UUID generation = UUID.randomUUID();
      final var runtimeDb = JdbcClient.create(new SingleConnectionDataSource(runtime, true));
      assertThat(
              runtimeDb.sql(
                      """
                      INSERT INTO market_data.market_data_generation (
                        singleton, generation_id, trading_session_id, artifact_day,
                        artifact_sha256, matching_image_digest, commands_topic_id, events_topic_id,
                        open_barriers_sha256, routing_algorithm_version, partition_count,
                        created_at_unix_ms)
                      VALUES (TRUE, ?, 'session', DATE '2026-12-01', ?,
                        'sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb',
                        ?, ?, ?, 'routing-v1', 5, 100)
                      """)
                  .params(
                      generation,
                      "a".repeat(64),
                      Uuid.randomUuid().toString(),
                      Uuid.randomUuid().toString(),
                      new byte[32])
                  .update())
          .isEqualTo(1);

      for (int partition = 0; partition < 5; partition++) {
        assertThat(
                runtimeDb.sql(
                        """
                        INSERT INTO market_data.market_data_partition_progress (
                          partition_id, expected_next_offset, prefix_sha256,
                          source_provenance_sha256, generation_id, updated_at_unix_ms)
                        VALUES (?, 1, ?, ?, ?, 100)
                        """)
                    .params(partition, new byte[32], new byte[32], generation)
                    .update())
            .isEqualTo(1);
      }
      assertThat(
              runtimeDb.sql(
                      """
                      INSERT INTO market_data.market_data_source_inbox (
                        partition_id, offset_value, event_id, payload_sha256,
                        source_input_offset, generation_id, received_at_unix_ms)
                      VALUES (0, 0, ?, ?, 0, ?, 100)
                      """)
                  .params(new byte[20], new byte[32], generation)
                  .update())
          .isEqualTo(1);

      final UUID order = UUID.randomUUID();
      assertWrite(runtimeDb,
          """
          INSERT INTO market_data.market_data_order_book_entries (
            order_id, account_id, generation_id, venue_mic, symbol, side, price_units,
            leaves_quantity_shares, last_event_id)
          VALUES (?, ?, ?, 'XTAI', '2330', 'B', 100, 50, ?)
          """, order, UUID.randomUUID(), generation, new byte[20]);
      assertWrite(runtimeDb,
          """
          INSERT INTO market_data.market_data_instrument_latest (
            venue_mic, symbol, instrument_sequence, snapshot_payload,
            source_event_id, source_partition_id, source_offset_value,
            generation_id, updated_at_unix_ms)
          VALUES ('XTAI', '2330', 1, ?, ?, 0, 0, ?, 100)
          """, new byte[] {1}, new byte[20], generation);

      assertRuntimeWritesAndDenials(runtime);
      JdbcClient.create(new SingleConnectionDataSource(administrator, true))
          .sql(
              """
              SELECT rolreplication, rolcreaterole, rolcreatedb, rolsuper
              FROM pg_roles WHERE rolname='market_data_runtime'
              """)
          .query(rows -> {
            for (int index = 1; index <= 4; index++) {
              assertThat(rows.getBoolean(index)).isFalse();
            }
          });
    }
  }

  private static void assertRuntimeWritesAndDenials(Connection runtime) {
    final var ds = new SingleConnectionDataSource(runtime, true);
    final var jdbc = new JdbcTemplate(ds);
    final var db = JdbcClient.create(ds);
    assertDenied(jdbc, "UPDATE market_data.market_data_generation "
        + "SET created_at_unix_ms=101");
    assertDenied(jdbc, "DELETE FROM market_data.market_data_generation");
    assertThat(db.sql(
        """
        UPDATE market_data.market_data_partition_progress
        SET updated_at_unix_ms = 101 WHERE partition_id = 0
        """).update()).isEqualTo(1);
    assertThat(db.sql("SELECT count(*) FROM market_data.market_data_source_inbox")
        .query(Integer.class).single()).isEqualTo(1);
    assertThat(db.sql(
        """
        UPDATE market_data.market_data_order_book_entries
        SET leaves_quantity_shares=49
        """).update()).isEqualTo(1);
    assertThat(db.sql(
        """
        UPDATE market_data.market_data_instrument_latest
        SET updated_at_unix_ms=101
        """).update()).isEqualTo(1);
    assertDenied(jdbc, "DELETE FROM market_data.market_data_partition_progress "
        + "WHERE partition_id = 4");
    assertDenied(jdbc, "UPDATE market_data.market_data_source_inbox "
        + "SET received_at_unix_ms=101");
    assertDenied(jdbc, "TRUNCATE market_data.market_data_source_inbox");
    assertDenied(jdbc, "SELECT * FROM market_data.flyway_schema_history");
    assertDenied(jdbc, "CREATE TABLE market_data.unauthorized (id integer)");
    assertDenied(jdbc, "SET ROLE market_data_migrator");
    assertDenied(jdbc, "SELECT * FROM account_service.owner_only");
    assertThat(db.sql("DELETE FROM market_data.market_data_order_book_entries").update())
        .isEqualTo(1);
    assertThat(db.sql("DELETE FROM market_data.market_data_instrument_latest").update())
        .isEqualTo(1);
    assertDenied(jdbc, "DELETE FROM market_data.market_data_source_inbox");
  }

  private static void assertDenied(JdbcTemplate jdbc, String statement) {
    assertThatThrownBy(() -> jdbc.execute(statement))
        .isInstanceOf(DataAccessException.class)
        .rootCause()
        .isInstanceOf(SQLException.class)
        .extracting(error -> ((SQLException) error).getSQLState())
        .isEqualTo("42501");
  }

  private static void assertWrite(JdbcClient db, String statement, Object... values) {
    assertThat(db.sql(statement).params(values).update()).isEqualTo(1);
  }

}
