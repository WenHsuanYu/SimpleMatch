package com.simplematch.tools.riskmatchinge2e;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.contracts.matching.runtime.v1.MatchingEventKey;
import com.simplematch.proto.v1.ArtifactIdentity;
import com.simplematch.proto.v1.matching.CloseBarrier;
import com.simplematch.proto.v1.matching.CommandHeader;
import com.simplematch.proto.v1.matching.MatchingCommand;
import com.simplematch.tools.riskmatchinge2e.TradingSessionFinalizationVerifier.KafkaTopics;
import com.simplematch.tools.riskmatchinge2e.TradingSessionFinalizationVerifier.SessionSpec;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * L2 real Kafka + PostgreSQL verification for #381 (SESSION-S05: Trading Session Finalization):
 * complete close convergence (respecting transactional commit-marker offset holes, offline FIX
 * delivery preservation, and MDS non-criticality) plus decisive unsafe/incomplete close refusals.
 */
@EmbeddedKafka(
    partitions = 5,
    topics = {"matching.commands", "matching.events", "account.lifecycle"},
    brokerProperties = {
      "transaction.state.log.replication.factor=1",
      "transaction.state.log.min.isr=1"
    })
class TradingSessionFinalizationVerifierTest {
  private static final LocalDate DAY = LocalDate.of(2026, 8, 17);
  private static final String SESSION = "2026-08-17-regular";
  private static final String ARTIFACT_SHA = "a".repeat(64);
  private static final SessionSpec SPEC = new SessionSpec(DAY, SESSION, 5);

  @Test
  @Timeout(120)
  void verifiesCompleteFinalizationAndRefusesIncompleteStates(EmbeddedKafkaBroker broker)
      throws Exception {
    try (var postgres = new PostgreSQLContainer("postgres:18.4")) {
      postgres.start();
      final DriverManagerDataSource ds =
          new DriverManagerDataSource(
              postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
      migrateAllSchemas(ds);
      verifyWithDatabase(broker, ds);
    }
  }

  private static void verifyWithDatabase(EmbeddedKafkaBroker broker, DriverManagerDataSource ds)
      throws Exception {
    final String bootstrap = broker.getBrokersAsString();

    final byte[] p0EventId = MatchingEventKey.encode(UUID.randomUUID(), 0);
    final byte[] p4EventId = MatchingEventKey.encode(UUID.randomUUID(), 0);
    final UUID accountEventId = UUID.randomUUID();
    final List<UUID> closeBarrierIds = new ArrayList<>(5);
    final String eventsTopicId;
    final long p0DataOffset;
    final long p4DataOffset;

    try (var admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap));
        var producer = transactionalProducer(bootstrap)) {
      producer.initTransactions();
      // Publish Close Barriers on all 5 partitions of matching.commands.
      final Map<TopicPartition, OffsetAndMetadata> matchingOffsets = new HashMap<>();
      producer.beginTransaction();
      for (int p = 0; p < 5; p++) {
        final UUID cmdId = UUID.randomUUID();
        closeBarrierIds.add(cmdId);
        final MatchingCommand close = closeBarrier(p, cmdId.toString());
        final long off =
            producer
                .send(
                    new ProducerRecord<>(
                        "matching.commands",
                        p,
                        cmdId.toString().getBytes(StandardCharsets.UTF_8),
                        close.toByteArray()))
                .get(15, TimeUnit.SECONDS)
                .offset();
        // Transactional commit appends a control marker at off + 1, so read_committed end = off + 2
        matchingOffsets.put(new TopicPartition("matching.commands", p), new OffsetAndMetadata(off + 2));
      }
      producer.commitTransaction();
      admin
          .alterConsumerGroupOffsets("matching-partition-consumer", matchingOffsets)
          .all()
          .get(15, TimeUnit.SECONDS);

      // Publish matching.events with transactional commit markers (physical offset holes!).
      producer.beginTransaction();
      p0DataOffset =
          producer
              .send(new ProducerRecord<>("matching.events", 0, p0EventId, new byte[] {1, 2, 3}))
              .get(15, TimeUnit.SECONDS)
              .offset();
      p4DataOffset =
          producer
              .send(new ProducerRecord<>("matching.events", 4, p4EventId, new byte[] {4, 5, 6}))
              .get(15, TimeUnit.SECONDS)
              .offset();
      producer.commitTransaction();

      // Publish one Account lifecycle finalization event.
      producer.beginTransaction();
      producer
          .send(
              new ProducerRecord<>(
                  "account.lifecycle",
                  0,
                  accountEventId.toString().getBytes(StandardCharsets.UTF_8),
                  new byte[] {7, 8, 9}))
          .get(15, TimeUnit.SECONDS);
      producer.commitTransaction();

      eventsTopicId =
          admin
              .describeTopics(List.of("matching.events"))
              .allTopicNames()
              .get(15, TimeUnit.SECONDS)
              .get("matching.events")
              .topicId()
              .toString();
    }

    final var db = JdbcClient.create(ds);
    try (Connection pg = ds.getConnection()) {
      seedConvergedState(
          db,
          eventsTopicId,
          new SeedEvents(
              new PartitionEvent(p0DataOffset, new Bytes(p0EventId)),
              new PartitionEvent(p4DataOffset, new Bytes(p4EventId)),
              accountEventId,
              List.copyOf(closeBarrierIds)));

      // Missing even one Close Barrier CDC observation must fail closed before observation arrives.
      assertThatThrownBy(
              () ->
                  TradingSessionFinalizationVerifier.verify(
                      bootstrap, pg, SPEC, KafkaTopics.STANDARD))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("Close Barrier");

      // Record the 5th Close Barrier observation (partition 4) so Risk finalization converges.
      db.sql(
              """
              INSERT INTO risk_service.cdc_delivery_observation (
                command_id, topic, partition_id, kafka_offset, observed_at_unix_ms, envelope_sha256)
              VALUES (?, 'matching.commands', 4, 0, 10, ?)
              """)
          .params(closeBarrierIds.get(4), new byte[32])
          .update();

      // Complete close succeeds even though market_data schema is completely empty (non-critical),
      // transactional commit-marker offset holes exist, and a FIX delivery intent is still PENDING.
      final var verified =
          TradingSessionFinalizationVerifier.verify(bootstrap, pg, SPEC, KafkaTopics.STANDARD);
      assertThat(verified.eventsTopicId()).isEqualTo(eventsTopicId);
      assertThat(verified.finalMatchingLogEndOffsets().get(0)).isEqualTo(p0DataOffset + 2);
      assertThat(verified.finalMatchingLogEndOffsets().get(4)).isEqualTo(p4DataOffset + 2);
      assertThat(verified.finalMatchingLogEndOffsets().get(1)).isZero();
      assertThat(verified.finalMatchingNextDataOffsets().get(0)).isEqualTo(p0DataOffset + 1);
      assertThat(verified.finalMatchingNextDataOffsets().get(4)).isEqualTo(p4DataOffset + 1);
      assertThat(verified.finalMatchingNextDataOffsets().get(1)).isZero();

      // Decisive refusals: each unsafe/incomplete condition fails closed.
      assertRefusedAfterMutation(
          bootstrap,
          pg,
          new MutationCase(
              """
              INSERT INTO risk_service.admission_journal (
                command_id, order_id, account_id, symbol, venue_mic, side, quantity,
                limit_price_units, order_type, tif, trading_day, sender_comp_id, target_comp_id,
                cl_ord_id, routing_partition, state, created_at_unix_ms, updated_at_unix_ms,
                artifact_trading_day, artifact_content_sha256, routing_algorithm_version)
              VALUES ('0198a000-0000-7000-8000-000000000099',
                      '0198a000-0000-7000-8000-000000000099',
                      '00000000-0000-0000-0000-000000000101', '2330', 'XTAI', 'SIDE_BUY', 1000,
                      10000000, 'ORDER_TYPE_LIMIT', 'TIME_IN_FORCE_ROD', '2026-08-17', 'T123401',
                      'XTAI', 'PEND-1', 0, 'PENDING', 10, 10, '2026-08-17',
                      'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', 'v1')
              """,
              "DELETE FROM risk_service.admission_journal WHERE cl_ord_id = 'PEND-1'",
              "PENDING"));

      assertRefusedAfterMutation(
          bootstrap,
          pg,
          new MutationCase(
              """
              INSERT INTO account_service.account_reservations (
                request_id, order_id, account_id, symbol, venue_mic, trading_day, side, quantity,
                limit_price, reserved_notional, status, created_at_unix_ms, updated_at_unix_ms,
                remaining_quantity, filled_quantity)
              VALUES ('0198a000-0000-7000-8000-000000000088',
                      '0198a000-0000-7000-8000-000000000088',
                      '00000000-0000-0000-0000-000000000101', '2330', 'XTAI', '2026-08-17',
                      'SIDE_BUY', 1000, 1000.0000, 1000000.0000, 'RESERVATION_STATUS_ACCEPTED',
                      10, 10, 1000, 0)
              """,
              "DELETE FROM account_service.account_reservations "
                  + "WHERE request_id = '0198a000-0000-7000-8000-000000000088'",
              "ACCEPTED"));

      assertRefusedAfterMutation(
          bootstrap,
          pg,
          new MutationCase(
              "UPDATE query_service.projection_checkpoint "
                  + "SET last_processed_offset = 9 "
                  + "WHERE source_topic = 'account.lifecycle' AND partition_id = 0",
              "UPDATE query_service.projection_checkpoint "
                  + "SET last_processed_offset = 0 "
                  + "WHERE source_topic = 'account.lifecycle' AND partition_id = 0",
              "account.lifecycle checkpoint did not match final boundary"));

      assertRefusedAfterMutation(
          bootstrap,
          pg,
          new MutationCase(
              "UPDATE persistence.matching_consumer_progress "
                  + "SET last_processed_offset = -1, last_event_id = NULL WHERE partition_id = 0",
              null,
              "last_processed_offset"));
    }
  }

  private record MutationCase(String mutateSql, String revertSql, String expectedMessage) {}

  private record PartitionEvent(long offset, Bytes eventId) {}

  private record SeedEvents(
      PartitionEvent p0,
      PartitionEvent p4,
      UUID accountEventId,
      List<UUID> closeBarrierIds) {}

  private static void assertRefusedAfterMutation(
      String bootstrap, Connection pg, MutationCase testCase) {
    final var db = JdbcClient.create(new SingleConnectionDataSource(pg, true));
    db.sql(testCase.mutateSql()).update();
    try {
      assertThatThrownBy(
              () ->
                  TradingSessionFinalizationVerifier.verify(
                      bootstrap, pg, SPEC, KafkaTopics.STANDARD))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining(testCase.expectedMessage());
    } finally {
      if (testCase.revertSql() != null) {
        db.sql(testCase.revertSql()).update();
      }
    }
  }

  private static void seedConvergedState(
      JdbcClient db, String eventsTopicId, SeedEvents seed) {
    // 1. Risk outbox + CDC observation for partitions 0..3 (partition 4 observed after refusal).
    for (int p = 0; p < 4; p++) {
      final UUID cmdId = seed.closeBarrierIds().get(p);
      db.sql(
              """
              INSERT INTO risk_service.outbox (
                command_id, topic, message_key, kafka_partition_id, payload, payload_type,
                headers_json, aggregate_type, aggregate_id, created_at_unix_ms, created_at)
              VALUES (?, 'matching.commands', ?, ?, ?, 'CloseBarrier', '{}', 'trading_session', ?,
                      10, TIMESTAMP '2026-08-17 05:30:00')
              """)
          .params(cmdId, cmdId.toString(), p, new byte[] {1}, SESSION)
          .update();
      db.sql(
              """
              INSERT INTO risk_service.cdc_delivery_observation (
                command_id, topic, partition_id, kafka_offset, observed_at_unix_ms, envelope_sha256)
              VALUES (?, 'matching.commands', ?, 0, 10, ?)
              """)
          .params(cmdId, p, new byte[32])
          .update();
    }

    // 2. Consumer progress tables across Account, Trade Ledger, Gateway, and Query.
    for (int p = 0; p < 5; p++) {
      final long offset = p == 0 ? seed.p0().offset() : (p == 4 ? seed.p4().offset() : -1L);
      final byte[] eventId =
          p == 0 ? seed.p0().eventId().toByteArray()
              : (p == 4 ? seed.p4().eventId().toByteArray() : null);
      final String eventIdHex = eventId == null ? null : HexFormat.of().formatHex(eventId);
      for (String table :
          List.of(
              "account_service.matching_event_consumer_progress",
              "persistence.matching_consumer_progress",
              "quickfix_gateway.matching_consumer_progress")) {
        db.sql(
                "INSERT INTO " + table
                    + " (consumer_name, partition_id, last_processed_offset, updated_at_unix_ms,"
                    + " source_topic_id, last_event_id) VALUES ('consumer', ?, ?, 10, ?, ?)")
            .params(p, offset, eventsTopicId, eventId)
            .update();
      }
      db.sql(
              """
              INSERT INTO query_service.projection_checkpoint (
                source_topic, partition_id, last_processed_offset, recovery_state,
                updated_at_unix_ms, source_topic_id, last_event_id)
              VALUES ('matching.events', ?, ?, 'READY', 10, ?, ?)
              """)
          .params(p, offset, eventsTopicId, eventIdHex)
          .update();
    }

    // 3. Account outbox event projected into Trading Query checkpoint + inbox.
    db.sql(
            """
            INSERT INTO account_service.outbox (
              event_id, topic, message_key, kafka_partition_id, payload, payload_type,
              headers_json, aggregate_type, aggregate_id, created_at_unix_ms, created_at)
            VALUES (?, 'account.lifecycle', 'acct', 0, ?, 'AccountLifecycleEvent', '{}',
                    'account_limit', 'acct', 10, TIMESTAMP '2026-08-17 05:30:00')
            """)
        .params(seed.accountEventId(), new byte[] {7})
        .update();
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
            VALUES (?, 'account.lifecycle', ?, 0, 0, 10)
            """)
        .params(seed.accountEventId().toString(), new byte[32])
        .update();

    // 4. Durable PENDING FIX delivery intent (offline FIX client must not block finalization).
    db.sql(
            """
            INSERT INTO quickfix_gateway.fix_delivery_intents (
              event_id, recipient_order_id, delivery_index, source_partition, source_offset,
              session_id, order_id, client_order_id, symbol, side, order_quantity, exec_id,
              exec_type, ord_status, last_quantity, last_price_units, cumulative_quantity,
              leaves_quantity, average_price_units, text, status, created_at_unix_ms)
            VALUES (?, ?, 0, 0, 0, 'FIX.4.4:XTAI->T123401', 'ORD-1', 'CL-1', '2330', 1, 1000,
                    'EXEC-1', 'C', 'C', 0, 0, 0, 0, 0, 'expired', 'PENDING', 10)
            """)
        .params(seed.p0().eventId().toByteArray(), UUID.randomUUID())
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
    migrate(ds, "risk_service", repoRoot.resolve("services/risk-service/src/main/resources/db/migration/risk-service"));
    migrate(ds, "account_service", repoRoot.resolve("services/account-service/src/main/resources/db/migration/account-service"));
    migrate(ds, "persistence", repoRoot.resolve("services/trade-ledger/src/main/resources/db/migration/trade-ledger"));
    migrate(ds, "query_service", repoRoot.resolve("services/trading-query/src/main/resources/db/migration/trading-query"));
    migrate(ds, "quickfix_gateway", repoRoot.resolve("services/quickfix-gateway/src/main/resources/db/migration/quickfix-gateway"));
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

  private static MatchingCommand closeBarrier(int partition, String commandId) {
    return MatchingCommand.newBuilder()
        .setHeader(
            CommandHeader.newBuilder()
                .setCommandId(commandId)
                .setTradingSessionId(SESSION)
                .setPartitionId(partition)
                .setArtifactIdentity(
                    ArtifactIdentity.newBuilder()
                        .setTradingDay(DAY.toString())
                        .setContentSha256(ARTIFACT_SHA))
                .setRoutingAlgorithmVersion("stable-least-loaded-v1"))
        .setCloseBarrier(CloseBarrier.getDefaultInstance())
        .build();
  }

  private static KafkaProducer<byte[], byte[]> transactionalProducer(String bootstrap) {
    return new KafkaProducer<>(
        Map.of(
            ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
            ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName(),
            ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName(),
            ProducerConfig.TRANSACTIONAL_ID_CONFIG, "finalization-test-" + UUID.randomUUID()));
  }
}
