package com.simplematch.tools.riskmatchinge2e;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.contracts.matching.runtime.v1.MatchingEventKey;
import com.simplematch.proto.v1.ArtifactIdentity;
import com.simplematch.proto.v1.matching.CloseBarrier;
import com.simplematch.proto.v1.matching.CommandHeader;
import com.simplematch.proto.v1.matching.MatchingCommand;
import com.simplematch.tools.riskmatchinge2e.DailySourceRotation.RotationRequest;
import com.simplematch.tools.riskmatchinge2e.DailySourceRotation.TopicContract;
import com.simplematch.tools.riskmatchinge2e.TradingSessionFinalizationVerifier.KafkaTopics;
import com.simplematch.tools.riskmatchinge2e.TradingSessionFinalizationVerifier.SessionSpec;
import com.sun.net.httpserver.HttpServer;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.test.jdbc.JdbcTestUtils;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * L2 real Kafka + PostgreSQL verification for #382 (SESSION-S06: CDC and Kafka Daily Rotation):
 * refuses source retirement before #408 durable Market Data completed-day proof, performs safe
 * outbox deletion (preserving permanent cdc_delivery_observation and market_data_trades), recreates
 * business topics with fresh topic IDs, initializes matching-partition-consumer explicitly to zero
 * (#422), and refuses to overwrite existing Matching progress.
 */
class DailySourceRotationTest {
  private static final LocalDate DAY = LocalDate.of(2026, 8, 17);
  private static final String SESSION = "2026-08-17-regular";
  private static final String ARTIFACT_SHA = "a".repeat(64);
  private static final SessionSpec SPEC = new SessionSpec(DAY, SESSION, 5);
  private static final TopicContract CONTRACT =
      new TopicContract(KafkaTopics.STANDARD, 5, (short) 1, 1);

  @Test
  @Timeout(120)
  void blocksRotationUntilMdsProofExistsThenRotatesCleanlyAndGuardsZeroInit() throws Exception {
    final var broker =
        new EmbeddedKafkaKraftBroker(1, 5, "matching.commands", "matching.events",
            "account.lifecycle");
    broker.brokerProperties(Map.of(
        "transaction.state.log.replication.factor", "1",
        "transaction.state.log.min.isr", "1"));
    final String prevEmbedded = System.getProperty(EmbeddedKafkaBroker.SPRING_EMBEDDED_KAFKA_BROKERS);
    final String prevBootstrap = System.getProperty("spring.kafka.bootstrap-servers");
    broker.afterPropertiesSet();
    try (var postgres = new PostgreSQLContainer("postgres:18.4")) {
      postgres.start();
      final var ds =
          new DriverManagerDataSource(
              postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
      migrateAllSchemas(ds);
      verifyRotationLifecycle(broker.getBrokersAsString(), ds);
    } finally {
      try {
        broker.destroy();
      } finally {
        restoreProperty(EmbeddedKafkaBroker.SPRING_EMBEDDED_KAFKA_BROKERS, prevEmbedded);
        restoreProperty("spring.kafka.bootstrap-servers", prevBootstrap);
      }
    }
  }

  private static void restoreProperty(String key, String previous) {
    if (previous == null) {
      System.clearProperty(key);
    } else {
      System.setProperty(key, previous);
    }
  }

  private static void verifyRotationLifecycle(String bootstrap, DriverManagerDataSource ds)
      throws Exception {
    final byte[] p0EventId = MatchingEventKey.encode(UUID.randomUUID(), 0);
    final UUID accountEventId = UUID.randomUUID();
    final List<UUID> closeBarrierIds = new ArrayList<>(5);
    final String eventsTopicId;
    final long p0DataOffset;

    try (var admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap));
        var producer = transactionalProducer(bootstrap)) {
      producer.initTransactions();
      final Map<TopicPartition, OffsetAndMetadata> matchingOffsets = new HashMap<>();
      producer.beginTransaction();
      for (int p = 0; p < 5; p++) {
        final UUID cmdId = UUID.randomUUID();
        closeBarrierIds.add(cmdId);
        final long off =
            producer
                .send(
                    new ProducerRecord<>(
                        "matching.commands",
                        p,
                        cmdId.toString().getBytes(StandardCharsets.UTF_8),
                        closeBarrier(p, cmdId.toString()).toByteArray()))
                .get(15, TimeUnit.SECONDS)
                .offset();
        matchingOffsets.put(
            new TopicPartition("matching.commands", p), new OffsetAndMetadata(off + 2));
      }
      producer.commitTransaction();
      admin
          .alterConsumerGroupOffsets("matching-partition-consumer", matchingOffsets)
          .all()
          .get(15, TimeUnit.SECONDS);

      producer.beginTransaction();
      p0DataOffset =
          producer
              .send(new ProducerRecord<>("matching.events", 0, p0EventId, new byte[] {1, 2, 3}))
              .get(15, TimeUnit.SECONDS)
              .offset();
      producer.commitTransaction();

      producer.beginTransaction();
      producer
          .send(
              new ProducerRecord<>(
                  "account.lifecycle",
                  0,
                  accountEventId.toString().getBytes(StandardCharsets.UTF_8),
                  new byte[] {7}))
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

    final var jdbc = new JdbcTemplate(ds);
    final var db = JdbcClient.create(ds);
    try (Connection pg = ds.getConnection()) {
      seedClosedDayState(
          db,
          eventsTopicId,
          new SeedData(
              new Bytes(p0EventId), p0DataOffset, accountEventId, List.copyOf(closeBarrierIds)));

      // 1. #381 critical finalization passes even while MDS completed-day proof is absent.
      final var finalization =
          TradingSessionFinalizationVerifier.verify(bootstrap, pg, SPEC, KafkaTopics.STANDARD);
      final var request = new RotationRequest(finalization, CONTRACT);

      // 2. #382 refuses source retirement before #408 durable Market Data proof exists.
      assertThatThrownBy(() -> DailySourceRotation.rotate(bootstrap, null, pg, request))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("Market Data completed-day proof is missing");

      // 3. Persist #408 completed-day proof + permanent trade row; prove active listener blocks.
      seedMarketDataCompletedDayProof(db, finalization, p0EventId);
      assertRefusesRotationWhileConsumerGroupActive(bootstrap, pg, request);

      // 4. Simulate partial prior failure (matching.commands already deleted) and verify Connect
      //    pause -> slot inactive -> idempotent topic recreation -> resume path succeeds cleanly.
      try (var admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap))) {
        admin.deleteTopics(List.of("matching.commands")).all().get(15, TimeUnit.SECONDS);
      }
      final var connect = StubConnectServer.start();
      final DailySourceRotation.RotatedTopics rotated;
      try {
        rotated = DailySourceRotation.rotate(bootstrap, connect.baseUrl(), pg, request);
        assertThat(connect.state("risk-service-outbox")).isEqualTo("RUNNING");
        assertThat(connect.state("account-service-outbox")).isEqualTo("RUNNING");
        assertThat(connect.sawStop("risk-service-outbox")).isTrue();
        assertThat(connect.sawStop("account-service-outbox")).isTrue();
      } finally {
        connect.close();
      }
      assertThat(rotated.commandsTopicId()).isNotEqualTo(finalization.commandsTopicId());
      assertThat(rotated.eventsTopicId()).isNotEqualTo(finalization.eventsTopicId());
      assertThat(rotated.accountLifecycleTopicId())
          .isNotEqualTo(finalization.accountLifecycleTopicId());

      // Outboxes are retired, while permanent CDC observations and MDS history remain intact.
      assertThat(JdbcTestUtils.countRowsInTable(jdbc, "risk_service.outbox")).isZero();
      assertThat(JdbcTestUtils.countRowsInTable(jdbc, "account_service.outbox")).isZero();
      assertThat(JdbcTestUtils.countRowsInTable(jdbc, "risk_service.cdc_delivery_observation"))
          .isEqualTo(5);
      assertThat(JdbcTestUtils.countRowsInTable(jdbc, "market_data.market_data_trades"))
          .isEqualTo(1);
      assertThat(JdbcTestUtils.countRowsInTable(jdbc, "market_data.market_data_completed_days"))
          .isEqualTo(1);

      // #422 explicit-zero Matching group initialized on fresh empty matching.commands and
      // refuses to overwrite existing committed progress.
      try (var admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap))) {
        final var offsets =
            admin
                .listConsumerGroupOffsets("matching-partition-consumer")
                .partitionsToOffsetAndMetadata()
                .get(15, TimeUnit.SECONDS);
        for (int p = 0; p < 5; p++) {
          assertThat(offsets.get(new TopicPartition("matching.commands", p)).offset()).isZero();
        }
        assertThatThrownBy(
                () ->
                    DailySourceRotation.initializeFreshMatchingGroupToZero(
                        admin, "matching.commands", 5))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("already has committed progress");
      }
    }
  }

  private static void assertRefusesRotationWhileConsumerGroupActive(
      String bootstrap, Connection pg, RotationRequest request) {
    try (var activeListener =
        new KafkaConsumer<byte[], byte[]>(
            Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                ConsumerConfig.GROUP_ID_CONFIG, "query-service-matching-events",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                    ByteArrayDeserializer.class.getName(),
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                    ByteArrayDeserializer.class.getName(),
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"))) {
      activeListener.subscribe(List.of("matching.events"));
      activeListener.poll(Duration.ofSeconds(3));
      assertThatThrownBy(() -> DailySourceRotation.rotate(bootstrap, null, pg, request))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("query-service-matching-events");
    }
  }

  private static final class StubConnectServer implements AutoCloseable {
    private final HttpServer server;
    private final Map<String, String> states = new ConcurrentHashMap<>();
    private final Map<String, Boolean> stopped = new ConcurrentHashMap<>();

    private StubConnectServer(HttpServer server) {
      this.server = server;
      states.put("risk-service-outbox", "RUNNING");
      states.put("account-service-outbox", "RUNNING");
    }

    static StubConnectServer start() throws Exception {
      final HttpServer server =
          HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
      final var stub = new StubConnectServer(server);
      server.createContext(
          "/connectors/",
          exchange -> {
            final String path = exchange.getRequestURI().getPath();
            final String[] parts = path.split("/", -1);
            final String connector = parts.length > 2 ? parts[2] : "";
            final String action = parts.length > 3 ? parts[3] : "";
            byte[] body = new byte[0];
            if ("PUT".equals(exchange.getRequestMethod()) && "stop".equals(action)) {
              stub.states.put(connector, "STOPPED");
              stub.stopped.put(connector, true);
              exchange.sendResponseHeaders(202, -1);
            } else if ("PUT".equals(exchange.getRequestMethod()) && "resume".equals(action)) {
              stub.states.put(connector, "RUNNING");
              exchange.sendResponseHeaders(202, -1);
            } else if ("GET".equals(exchange.getRequestMethod()) && "status".equals(action)) {
              final String state = stub.states.getOrDefault(connector, "FAILED");
              final String tasks =
                  "STOPPED".equals(state)
                      ? "[]"
                      : "[{\"id\":0,\"state\":\"" + state + "\"}]";
              body =
                  ("{\"name\":\"" + connector + "\",\"connector\":{\"state\":\"" + state
                          + "\"},\"tasks\":" + tasks + "}")
                      .getBytes(StandardCharsets.UTF_8);
              exchange.sendResponseHeaders(200, body.length);
              exchange.getResponseBody().write(body);
            } else {
              exchange.sendResponseHeaders(404, -1);
            }
            exchange.close();
          });
      server.start();
      return stub;
    }

    String baseUrl() {
      return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    String state(String connector) {
      return states.get(connector);
    }

    boolean sawStop(String connector) {
      return Boolean.TRUE.equals(stopped.get(connector));
    }

    @Override
    public void close() {
      server.stop(0);
    }
  }

  private record SeedData(
      Bytes p0EventId, long p0Offset, UUID accountEventId, List<UUID> closeBarrierIds) {}

  private static void seedClosedDayState(JdbcClient db, String eventsTopicId, SeedData seed) {
    for (int p = 0; p < 5; p++) {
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
      final long offset = p == 0 ? seed.p0Offset() : -1L;
      final byte[] eventId = p == 0 ? seed.p0EventId().toByteArray() : null;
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
  }

  private static void seedMarketDataCompletedDayProof(
      JdbcClient db,
      TradingSessionFinalizationVerifier.VerifiedFinalization finalization,
      byte[] tradeEventId) {
    final UUID generationId = UUID.randomUUID();
    db.sql(
            """
            INSERT INTO market_data.market_data_trades (
              event_id, trading_day, trading_session_id, venue_mic, symbol, executed_at_unix_ms,
              price_units, quantity_shares, aggressor_side, source_topic_id, source_partition_id,
              source_offset_value, source_input_offset, generation_id)
            VALUES (?, ?, ?, 'XTAI', '2330', 1786944000000, 10000000, 1000, 'B', ?, 0, 0, 1, ?)
            """)
        .params(tradeEventId, DAY, SESSION, finalization.eventsTopicId(), generationId)
        .update();
    db.sql(
            """
            INSERT INTO market_data.market_data_completed_days (
              trading_day, trading_session_id, generation_id, artifact_sha256,
              routing_algorithm_version, commands_topic_id, events_topic_id,
              partition_count, completed_at_unix_ms)
            VALUES (?, ?, ?, ?, 'stable-least-loaded-v1', ?, ?, 5, 100)
            """)
        .params(
            DAY,
            SESSION,
            generationId,
            ARTIFACT_SHA,
            finalization.commandsTopicId(),
            finalization.eventsTopicId())
        .update();
    for (var entry : finalization.finalMatchingNextDataOffsets().entrySet()) {
      db.sql(
              """
              INSERT INTO market_data.market_data_completed_day_partitions (
                trading_day, partition_id, final_next_offset, prefix_sha256,
                source_provenance_sha256)
              VALUES (?, ?, ?, ?, ?)
              """)
          .params(DAY, entry.getKey(), entry.getValue(), new byte[32], new byte[32])
          .update();
    }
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
            "quickfix_gateway_runtime",
            "market_data_runtime")) {
      jdbc.execute(
          "DO $$ BEGIN CREATE ROLE " + role
              + "; EXCEPTION WHEN duplicate_object THEN NULL; END $$;");
    }
    for (String schema :
        List.of("risk_service", "account_service", "persistence", "query_service",
            "quickfix_gateway", "market_data")) {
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
    migrate(ds, "market_data",
        repoRoot.resolve("services/market-data-service/src/main/resources/db/migration/market-data-service"));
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
            ProducerConfig.TRANSACTIONAL_ID_CONFIG, "rotation-test-" + UUID.randomUUID()));
  }
}
