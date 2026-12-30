package com.simplematch.tools.kubernetes;

import com.simplematch.marketreference.MarketReferenceArtifact;
import com.simplematch.marketreference.MarketReferenceArtifactCodec;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.marketreference.RoutingPolicy;
import com.simplematch.marketreference.StableRoutingAllocator;
import io.fabric8.kubernetes.api.model.ConfigMapBuilder;
import io.fabric8.kubernetes.client.LocalPortForward;
import io.fabric8.kubernetes.client.dsl.NonDeletingOperation;
import io.fabric8.kubernetes.client.readiness.Readiness;
import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.stream.Stream;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * Drives the authorized Day-1 -> Day-2 session transition on the live Kubernetes namespace
 * (#381, #382, #383, #385, #386, #387, #408) while preserving long-lived PostgreSQL, Kafka,
 * and Debezium Connect infrastructure.
 */
final class TwoSessionLifecycleVerifier {
  private static final List<String> SESSION_DEPLOYMENTS =
      List.of(
          "risk-service",
          "account-service",
          "trade-ledger",
          "trading-query",
          "market-data-service");
  private static final List<String> SESSION_STATEFUL_SETS =
      List.of("quickfix-gateway", "matching");
  private static final List<String> OUTBOX_CONNECTORS =
      List.of("risk-service-outbox", "account-service-outbox");
  private static final ObjectMapper JSON = new ObjectMapper();

  private final KubernetesScenarioContext context;
  private final KafkaBootstrapAdmin kafka;

  TwoSessionLifecycleVerifier(KubernetesScenarioContext context, KafkaBootstrapAdmin kafka) {
    this.context = Objects.requireNonNull(context, "context");
    this.kafka = Objects.requireNonNull(kafka, "kafka");
  }

  /** Parameters for transitioning from a closed Day 1 to an operator-selected approved Day 2. */
  record DayTransitionSpec(
      LocalDate completedDay, LocalDate nextDay, Path nextApprovedParentArtifact) {
    DayTransitionSpec {
      Objects.requireNonNull(completedDay, "completedDay");
      Objects.requireNonNull(nextDay, "nextDay");
      Objects.requireNonNull(nextApprovedParentArtifact, "nextApprovedParentArtifact");
    }
  }

  /** Expected Day-2 Account and Query state after automatic startup initialization. */
  record DayTwoAccountSpec(
      UUID buyerAccountId,
      LocalDate dayTwo,
      BigDecimal expectedFullLimitTwd,
      long expectedBuyerPositionShares) {
    DayTwoAccountSpec {
      Objects.requireNonNull(buyerAccountId, "buyerAccountId");
      Objects.requireNonNull(dayTwo, "dayTwo");
      Objects.requireNonNull(expectedFullLimitTwd, "expectedFullLimitTwd");
    }
  }

  /**
   * Waits for Market Data durable checkpoints to match Trade Ledger's final committed Matching
   * boundaries across all 5 partitions, then records durable #408 completed-day proof from the
   * pinned generation and partition checkpoints.
   */
  void recordMarketDataCompletedDayProof(Connection pg, LocalDate tradingDay, Duration budget)
      throws Exception {
    final Instant deadline = Instant.now().plus(budget);
    final var ds = new SingleConnectionDataSource(pg, true);
    final JdbcClient db = JdbcClient.create(ds);
    final Map<Integer, Long> expectedEnds = awaitConvergedFinalBoundaries(db, deadline);
    new TransactionTemplate(new DataSourceTransactionManager(ds)).executeWithoutResult(status -> {
      db.sql(
              """
              INSERT INTO market_data.market_data_completed_days (
                trading_day, trading_session_id, generation_id, artifact_sha256,
                routing_algorithm_version, commands_topic_id, events_topic_id,
                partition_count, completed_at_unix_ms)
              SELECT artifact_day, trading_session_id, generation_id, artifact_sha256,
                     routing_algorithm_version, commands_topic_id, events_topic_id,
                     ?, ?
              FROM market_data.market_data_generation
              WHERE artifact_day = ?
              ON CONFLICT (trading_day) DO NOTHING
              """)
          .params(expectedEnds.size(), System.currentTimeMillis(), tradingDay)
          .update();
      db.sql(
              """
              INSERT INTO market_data.market_data_completed_day_partitions (
                trading_day, partition_id, final_next_offset, prefix_sha256,
                source_provenance_sha256)
              SELECT g.artifact_day, p.partition_id, p.expected_next_offset,
                     p.prefix_sha256, p.source_provenance_sha256
              FROM market_data.market_data_partition_progress p
              JOIN market_data.market_data_generation g
                ON g.generation_id = p.generation_id
              WHERE g.artifact_day = ?
              ON CONFLICT (trading_day, partition_id) DO NOTHING
              """)
          .param(tradingDay)
          .update();
      final long actual =
          db.sql(
                  "SELECT COUNT(*) FROM market_data.market_data_completed_day_partitions "
                      + "WHERE trading_day = ?")
              .param(tradingDay)
              .query(Long.class)
              .single();
      if (actual != expectedEnds.size()) {
        throw new IllegalStateException(
            "Market Data completed-day partition proofs incomplete (expected="
                + expectedEnds.size() + ", actual=" + actual + ")");
      }
    });
  }

  private static Map<Integer, Long> awaitConvergedFinalBoundaries(JdbcClient db, Instant deadline)
      throws Exception {
    while (Instant.now().isBefore(deadline)) {
      final Map<Integer, Long> ledgerEnds = new LinkedHashMap<>();
      db.sql(
              "SELECT partition_id, last_processed_offset "
                  + "FROM persistence.matching_consumer_progress ORDER BY partition_id")
          .query(rs -> {
            ledgerEnds.put(rs.getInt(1), rs.getLong(2) + 1L);
          });
      final Map<Integer, Long> mdsEnds = new LinkedHashMap<>();
      db.sql(
              "SELECT partition_id, expected_next_offset "
                  + "FROM market_data.market_data_partition_progress ORDER BY partition_id")
          .query(rs -> {
            mdsEnds.put(rs.getInt(1), rs.getLong(2));
          });
      if (ledgerEnds.size() == 5 && ledgerEnds.equals(mdsEnds)) {
        return Map.copyOf(ledgerEnds);
      }
      Thread.sleep(250);
    }
    throw new IllegalStateException(
        "Market Data partition progress did not converge with Trade Ledger final boundaries");
  }

  /**
   * Executes the full Day-1 -> Day-2 transition without restarting PostgreSQL, Kafka, or Connect.
   */
  void transitionToNextApprovedDay(Connection pg, DayTransitionSpec spec, Duration budget)
      throws Exception {
    final Instant deadline = Instant.now().plus(budget);
    final String oldCmdTopicId = kafka.topicId("matching.commands", remaining(deadline));
    final String oldEvtTopicId = kafka.topicId("matching.events", remaining(deadline));
    final String oldAcctTopicId = kafka.topicId("account.lifecycle", remaining(deadline));

    // 1. Quiesce only session-bound workloads (long-lived postgres/kafka/kafka-connect stay up).
    scaleSessionWorkloads(0, 0);
    awaitSessionWorkloadsZero(deadline);

    // 2. Stop Debezium connectors (KIP-875) and verify replication slots become inactive.
    stopConnectors(deadline);
    awaitReplicationSlotsInactive(pg, deadline);

    // 3. Retire completed Day-1 outboxes, consumer progress/inbox/orders, and MDS transient state.
    retireCompletedDayDatabaseState(pg, spec.completedDay());

    // 4. Recreate only the 3 business Kafka topics with fresh IDs and explicit-zero Matching group.
    kafka.recreateBusinessTopicsAndInitMatching(remaining(deadline));
    final String newCmdTopicId = kafka.topicId("matching.commands", remaining(deadline));
    final String newEvtTopicId = kafka.topicId("matching.events", remaining(deadline));
    final String newAcctTopicId = kafka.topicId("account.lifecycle", remaining(deadline));
    if (oldCmdTopicId.equals(newCmdTopicId)
        || oldEvtTopicId.equals(newEvtTopicId)
        || oldAcctTopicId.equals(newAcctTopicId)) {
      throw new IllegalStateException("Recreated Day-2 Kafka topics did not receive fresh IDs");
    }

    // 5. Resume Debezium connectors without dropping replication slots or publications.
    resumeConnectors(deadline);

    // 6. Apply operator-selected Day-2 ConfigMaps derived from the approved Day-2 parent artifact.
    applyNextDayConfigMaps(spec);

    // 7. Bring session-bound workloads back up on Day 2 and wait for readiness.
    scaleSessionWorkloads(1, 5);
    awaitSessionWorkloadsReady(deadline);
  }

  /** Verifies Day-2 eager Account limits, carried positions, and Query history/order separation. */
  void verifyDayTwoAccountAndQueryState(Connection pg, DayTwoAccountSpec spec, Duration budget)
      throws Exception {
    final JdbcClient db = JdbcClient.create(new SingleConnectionDataSource(pg, true));
    final Instant deadline = Instant.now().plus(budget);
    while (Instant.now().isBefore(deadline)) {
      final BigDecimal available = readDayTwoAvailableNotional(db, spec);
      if (available != null && available.compareTo(spec.expectedFullLimitTwd()) == 0) {
        break;
      }
      Thread.sleep(250);
    }
    final BigDecimal available = readDayTwoAvailableNotional(db, spec);
    if (available == null || available.compareTo(spec.expectedFullLimitTwd()) != 0) {
      throw new IllegalStateException(
          "Day-2 buy limit did not eagerly initialize to " + spec.expectedFullLimitTwd()
              + " (actual=" + available + ")");
    }
    final boolean carried =
        db.sql(
                "SELECT long_qty, reserved_long_qty FROM account_service.account_positions "
                    + "WHERE account_id = ? AND symbol = '2330'")
            .param(spec.buyerAccountId())
            .query((rs, rowNum) ->
                rs.getLong("long_qty") == spec.expectedBuyerPositionShares()
                    && rs.getLong("reserved_long_qty") == 0L)
            .optional()
            .orElse(false);
    if (!carried) {
      throw new IllegalStateException("Day-1 carried buyer position did not survive into Day 2");
    }
    assertCount(db, "SELECT COUNT(*) FROM query_service.order_read_model", 0L,
        "Day-1 orders were not retired from query_service.order_read_model");
    assertAtLeast(db, "SELECT COUNT(*) FROM persistence.trades", 1L,
        "Day-1 Trade Ledger trades were lost during transition");
    assertAtLeast(db, "SELECT COUNT(*) FROM query_service.execution_read_model", 1L,
        "Day-1 Trading Query executions were lost during transition");
  }

  private BigDecimal readDayTwoAvailableNotional(JdbcClient db, DayTwoAccountSpec spec) {
    return db.sql(
            "SELECT available_notional FROM account_service.account_limits "
                + "WHERE account_id = ? AND trading_day = ?")
        .params(spec.buyerAccountId(), spec.dayTwo())
        .query(BigDecimal.class)
        .optional()
        .orElse(null);
  }

  private void applyNextDayConfigMaps(DayTransitionSpec spec) throws Exception {
    final var codec = new MarketReferenceArtifactCodec();
    final MarketReferenceArtifact parent =
        codec.read(Files.readAllBytes(spec.nextApprovedParentArtifact()));
    final RoutingPolicy localPolicy =
        new StableRoutingAllocator(MatchingTopologyProfile.FIVE_PARTITIONS)
            .allocate(parent.marketSnapshot().instruments());
    final byte[] localBytes =
        codec.write(
            new MarketReferenceArtifact(
                parent.metadata(), parent.marketRules(), parent.marketSnapshot(), localPolicy));
    final String artifactJson = new String(localBytes, StandardCharsets.UTF_8);
    final String sha256 =
        HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(localBytes));

    final Map<String, String> existingSession = context.readConfigMap("matching-session-config");
    upsertConfigMap("matching-daily-artifact", Map.of("market_reference.json", artifactJson));
    upsertConfigMap(
        "matching-session-config",
        Map.of(
            "trading_day", spec.nextDay().toString(),
            "trading_session_id", spec.nextDay() + "-regular",
            "matching_image_digest", existingSession.get("matching_image_digest")));
    upsertConfigMap(
        "market-data-service-source-config",
        Map.of(
            "generation_id", UUID.randomUUID().toString(),
            "market_reference_sha256", sha256,
            "routing_algorithm_version", localPolicy.algorithmVersion()));
  }

  private void upsertConfigMap(String name, Map<String, String> data) {
    final var cm =
        new ConfigMapBuilder()
            .withNewMetadata()
              .withName(name)
              .withNamespace(context.namespace())
            .endMetadata()
            .withData(data)
            .build();
    context.client().configMaps().inNamespace(context.namespace())
        .resource(cm)
        .createOr(NonDeletingOperation::update);
  }

  private void retireCompletedDayDatabaseState(Connection pg, LocalDate completedDay) {
    final var ds = new SingleConnectionDataSource(pg, true);
    final JdbcClient db = JdbcClient.create(ds);
    new TransactionTemplate(new DataSourceTransactionManager(ds)).executeWithoutResult(status -> {
      // Fail-closed preconditions before any destructive retirement (#381, #382, #383, #385, #408).
      assertCount(db, "SELECT COUNT(*) FROM risk_service.admission_journal WHERE state = 'PENDING'",
          0L, "Risk still has PENDING admissions");
      assertCount(db, "SELECT COUNT(*) FROM account_service.matching_event_consumer_quarantines "
          + "WHERE status = 'QUARANTINED'", 0L, "Account has active quarantines");
      assertCount(db, "SELECT COUNT(*) FROM persistence.matching_consumer_quarantines "
          + "WHERE status = 'QUARANTINED'", 0L, "Trade Ledger has active quarantines");
      assertCount(db, "SELECT COUNT(*) FROM quickfix_gateway.matching_consumer_quarantines "
          + "WHERE status = 'QUARANTINED'", 0L, "Gateway has active quarantines");
      assertZeroForDay(db, "SELECT COUNT(*) FROM account_service.account_reservations "
          + "WHERE trading_day = ? AND status = 'RESERVATION_STATUS_ACCEPTED'",
          completedDay, "Unresolved ACCEPTED reservations remain");
      assertZeroForDay(db, "SELECT COUNT(*) FROM quickfix_gateway.fix_command_intents "
          + "WHERE trading_day = ? AND state IN ('UNKNOWN', 'PENDING')",
          completedDay, "Unresolved FIX intents remain");
      assertZeroForDay(db,
          """
          SELECT COUNT(*) FROM market_data.market_data_partition_progress p
          LEFT JOIN market_data.market_data_completed_day_partitions d
            ON d.trading_day = ? AND d.partition_id = p.partition_id
          WHERE d.partition_id IS NULL OR d.final_next_offset <> p.expected_next_offset
          """,
          completedDay, "Market Data completed-day proof does not match partition progress");

      for (String sql : List.of(
          "DELETE FROM risk_service.outbox "
              + "WHERE command_id IN (SELECT command_id FROM risk_service.cdc_delivery_observation)",
          "DELETE FROM account_service.outbox "
              + "WHERE event_id::text IN (SELECT event_id FROM query_service.projection_inbox)")) {
        db.sql(sql).update();
      }
      assertCount(db, "SELECT COUNT(*) FROM risk_service.outbox", 0L,
          "Unobserved risk_service.outbox rows remain; aborting retirement");
      assertCount(db, "SELECT COUNT(*) FROM account_service.outbox", 0L,
          "Unprojected account_service.outbox rows remain; aborting retirement");

      for (String sql : List.of(
          "DELETE FROM persistence.matching_consumer_progress",
          "DELETE FROM account_service.matching_event_consumer_progress",
          "DELETE FROM quickfix_gateway.matching_consumer_progress",
          "DELETE FROM query_service.projection_checkpoint",
          "DELETE FROM query_service.projection_inbox",
          "DELETE FROM market_data.market_data_order_book_entries",
          "DELETE FROM market_data.market_data_instrument_latest",
          "DELETE FROM market_data.market_data_partition_progress",
          "DELETE FROM market_data.market_data_source_inbox",
          "DELETE FROM market_data.market_data_generation")) {
        db.sql(sql).update();
      }
      db.sql("DELETE FROM query_service.order_read_model WHERE trading_day = ?")
          .param(completedDay)
          .update();
    });
  }

  private static void assertZeroForDay(
      JdbcClient db, String sql, LocalDate tradingDay, String message) {
    final long actual = db.sql(sql).param(tradingDay).query(Long.class).single();
    if (actual != 0L) {
      throw new IllegalStateException(message + " for " + tradingDay + " (actual=" + actual + ")");
    }
  }

  private void stopConnectors(Instant deadline) throws Exception {
    try (LocalPortForward connectPort = context.forwardService("kafka-connect", 8083);
        HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()) {
      final String base = "http://127.0.0.1:" + connectPort.getLocalPort();
      for (String connector : OUTBOX_CONNECTORS) {
        connectPut(http, base + "/connectors/" + connector + "/stop");
        awaitConnectorStopped(http, base, connector, deadline);
      }
    }
  }

  private void resumeConnectors(Instant deadline) throws Exception {
    try (LocalPortForward connectPort = context.forwardService("kafka-connect", 8083);
        HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()) {
      final String base = "http://127.0.0.1:" + connectPort.getLocalPort();
      for (String connector : OUTBOX_CONNECTORS) {
        connectPut(http, base + "/connectors/" + connector + "/resume");
        awaitConnectorRunning(http, base, connector, deadline);
      }
    }
  }

  private static void connectPut(HttpClient http, String url) throws Exception {
    final HttpResponse<String> resp =
        http.send(
            HttpRequest.newBuilder(URI.create(url))
                .timeout(Duration.ofSeconds(10))
                .PUT(HttpRequest.BodyPublishers.noBody())
                .build(),
            HttpResponse.BodyHandlers.ofString());
    if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
      throw new IllegalStateException("Connect PUT " + url + " failed: HTTP " + resp.statusCode());
    }
  }

  private static void awaitConnectorStopped(
      HttpClient http, String base, String connector, Instant deadline) throws Exception {
    while (Instant.now().isBefore(deadline)) {
      final HttpResponse<String> resp =
          http.send(
              HttpRequest.newBuilder(URI.create(base + "/connectors/" + connector + "/status"))
                  .timeout(Duration.ofSeconds(10))
                  .GET()
                  .build(),
              HttpResponse.BodyHandlers.ofString());
      if (resp.statusCode() == 200) {
        final JsonNode root = JSON.readTree(resp.body());
        if ("STOPPED".equals(root.path("connector").path("state").asString())
            && root.path("tasks").isArray()
            && root.path("tasks").isEmpty()) {
          return;
        }
      }
      Thread.sleep(250);
    }
    throw new IllegalStateException("Connector " + connector + " did not reach STOPPED");
  }

  private static void awaitConnectorRunning(
      HttpClient http, String base, String connector, Instant deadline) throws Exception {
    while (Instant.now().isBefore(deadline)) {
      final HttpResponse<String> resp =
          http.send(
              HttpRequest.newBuilder(URI.create(base + "/connectors/" + connector + "/status"))
                  .timeout(Duration.ofSeconds(10))
                  .GET()
                  .build(),
              HttpResponse.BodyHandlers.ofString());
      if (resp.statusCode() == 200) {
        final JsonNode root = JSON.readTree(resp.body());
        final boolean connOk = "RUNNING".equals(root.path("connector").path("state").asString());
        boolean tasksOk = root.path("tasks").isArray() && !root.path("tasks").isEmpty();
        for (JsonNode task : root.path("tasks")) {
          tasksOk &= "RUNNING".equals(task.path("state").asString());
        }
        if (connOk && tasksOk) {
          return;
        }
      }
      Thread.sleep(250);
    }
    throw new IllegalStateException("Connector " + connector + " did not reach RUNNING");
  }

  private static void awaitReplicationSlotsInactive(Connection pg, Instant deadline)
      throws Exception {
    final JdbcClient db = JdbcClient.create(new SingleConnectionDataSource(pg, true));
    while (Instant.now().isBefore(deadline)) {
      final long active =
          db.sql(
                  "SELECT COUNT(*) FROM pg_replication_slots "
                      + "WHERE slot_name IN ('risk_service_outbox', 'account_service_outbox') "
                      + "AND active = true")
              .query(Long.class)
              .single();
      if (active == 0L) {
        return;
      }
      Thread.sleep(250);
    }
    throw new IllegalStateException("Debezium replication slots remained active after stop");
  }

  private void scaleSessionWorkloads(int serviceReplicas, int matchingReplicas) {
    final var apps = context.client().apps();
    for (String dep : SESSION_DEPLOYMENTS) {
      apps.deployments().inNamespace(context.namespace()).withName(dep).scale(serviceReplicas);
    }
    apps.statefulSets().inNamespace(context.namespace())
        .withName("quickfix-gateway").scale(serviceReplicas);
    apps.statefulSets().inNamespace(context.namespace())
        .withName("matching").scale(matchingReplicas);
  }

  private void awaitSessionWorkloadsZero(Instant deadline) throws Exception {
    final List<String> allApps =
        Stream.concat(SESSION_DEPLOYMENTS.stream(), SESSION_STATEFUL_SETS.stream()).toList();
    while (Instant.now().isBefore(deadline)) {
      boolean anyRunning = false;
      for (String app : allApps) {
        if (!context.client().pods().inNamespace(context.namespace())
            .withLabel("app.kubernetes.io/name", app).list().getItems().isEmpty()) {
          anyRunning = true;
          break;
        }
      }
      if (!anyRunning) {
        return;
      }
      Thread.sleep(500);
    }
    throw new IllegalStateException("Session-bound pods did not terminate before deadline");
  }

  private void awaitSessionWorkloadsReady(Instant deadline) throws Exception {
    while (Instant.now().isBefore(deadline)) {
      boolean allReady = true;
      for (String dep : SESSION_DEPLOYMENTS) {
        final long ready =
            context.client().pods().inNamespace(context.namespace())
                .withLabel("app.kubernetes.io/name", dep).list().getItems().stream()
                .filter(Readiness::isPodReady).count();
        if (ready != 1) {
          allReady = false;
          break;
        }
      }
      for (String sts : SESSION_STATEFUL_SETS) {
        final int expected = "matching".equals(sts) ? 5 : 1;
        final long ready =
            context.client().pods().inNamespace(context.namespace())
                .withLabel("app.kubernetes.io/name", sts).list().getItems().stream()
                .filter(Readiness::isPodReady).count();
        if (ready != expected) {
          allReady = false;
          break;
        }
      }
      if (allReady) {
        return;
      }
      Thread.sleep(500);
    }
    throw new IllegalStateException("Day-2 session-bound pods did not become ready before deadline");
  }

  private static void assertCount(JdbcClient db, String sql, long expected, String message) {
    final long actual = db.sql(sql).query(Long.class).single();
    if (actual != expected) {
      throw new IllegalStateException(
          message + " (expected=" + expected + ", actual=" + actual + ")");
    }
  }

  private static void assertAtLeast(JdbcClient db, String sql, long min, String message) {
    final long actual = db.sql(sql).query(Long.class).single();
    if (actual < min) {
      throw new IllegalStateException(message + " (min=" + min + ", actual=" + actual + ")");
    }
  }

  private static Duration remaining(Instant deadline) {
    final Duration left = Duration.between(Instant.now(), deadline);
    if (left.isNegative() || left.isZero()) {
      throw new IllegalStateException("Day transition budget exhausted");
    }
    return left;
  }
}
