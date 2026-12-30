package com.simplematch.tools.riskmatchinge2e;

import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.tools.riskmatchinge2e.TradingSessionFinalizationVerifier.KafkaTopics;
import com.simplematch.tools.riskmatchinge2e.TradingSessionFinalizationVerifier.VerifiedFinalization;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsOptions;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsSpec;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * Performs safe daily CDC outbox retirement and Kafka business-topic recreation (#382).
 *
 * <p>Rotation is strictly fail-closed: it requires both {@link VerifiedFinalization} (#381) and
 * durable Market Data completed-day proof (#408) through all final Matching boundaries before
 * pausing Debezium connectors, deleting completed outbox rows under non-runtime ownership,
 * recreating only the three business topics with fresh topic IDs, initializing {@code
 * matching-partition-consumer} explicitly to zero (#422), and resuming Debezium without dropping
 * replication slots, publications, or Connect offsets.
 */
public final class DailySourceRotation {
  private static final String MATCHING_GROUP = "matching-partition-consumer";
  /** Canonical Kafka consumer groups that must have zero active members during rotation. */
  public static final List<String> SESSION_CONSUMER_GROUPS =
      List.of(
          MATCHING_GROUP,
          "risk-cdc-delivery",
          "account-final-matching-events",
          "persistence-matching-events",
          "quickfix-gateway-0",
          "query-service-matching-events",
          "query-service-account-lifecycle",
          "market-data-service");
  private static final Duration KAFKA_TIMEOUT = Duration.ofSeconds(20);
  private static final Duration TOPIC_WAIT_TIMEOUT = Duration.ofSeconds(30);
  private static final List<String> OUTBOX_CONNECTORS =
      List.of("risk-service-outbox", "account-service-outbox");
  private static final List<String> OUTBOX_REPLICATION_SLOTS =
      List.of("risk_service_outbox", "account_service_outbox");
  private static final ObjectMapper JSON = new ObjectMapper();

  private DailySourceRotation() {}

  /** Target Kafka topic topology and durability settings for recreated daily business topics. */
  public record TopicContract(
      KafkaTopics topics, int partitionCount, short replicationFactor, int minInSyncReplicas) {
    /** Validates topic names and replication invariants. */
    public TopicContract {
      Objects.requireNonNull(topics, "topics");
      MatchingTopologyProfile.fromPartitionCount(partitionCount);
      if (replicationFactor < 1 || minInSyncReplicas < 1
          || minInSyncReplicas > replicationFactor) {
        throw new IllegalArgumentException("Invalid replicationFactor / minInSyncReplicas");
      }
    }
  }

  /** Fresh Kafka topic identities established after authorized daily rotation. */
  public record RotatedTopics(
      String commandsTopicId, String eventsTopicId, String accountLifecycleTopicId) {
    /** Requires non-blank topic IDs. */
    public RotatedTopics {
      requireNonBlank(commandsTopicId, "commandsTopicId");
      requireNonBlank(eventsTopicId, "eventsTopicId");
      requireNonBlank(accountLifecycleTopicId, "accountLifecycleTopicId");
    }
  }

  /**
   * Verifies that durable Market Data completed-day proof (#408) matches every final committed
   * Matching boundary from #381 before any destructive source retirement is allowed.
   */
  public static void requireMarketDataCompletedDayProof(
      Connection pg, VerifiedFinalization finalization) {
    Objects.requireNonNull(pg, "pg");
    Objects.requireNonNull(finalization, "finalization");

    final JdbcClient db = JdbcClient.create(new SingleConnectionDataSource(pg, true));
    final Map<Integer, Long> expectedEnds = finalization.finalMatchingNextDataOffsets();
    final boolean identityMatches =
        db.sql(
                """
                SELECT trading_session_id, commands_topic_id, events_topic_id, partition_count
                FROM market_data.market_data_completed_days
                WHERE trading_day = ?
                """)
            .param(finalization.tradingDay())
            .query((rs, rowNum) ->
                finalization.tradingSessionId().equals(rs.getString(1))
                    && finalization.commandsTopicId().equals(rs.getString(2))
                    && finalization.eventsTopicId().equals(rs.getString(3))
                    && rs.getInt(4) == expectedEnds.size())
            .optional()
            .orElseThrow(
                () ->
                    new IllegalStateException(
                        "Cannot rotate sources: Market Data completed-day proof is missing for "
                            + finalization.tradingDay()));
    if (!identityMatches) {
      throw new IllegalStateException(
          "Cannot rotate sources: Market Data completed-day proof identity disagrees with "
              + "verified finalization for " + finalization.tradingDay());
    }

    final Map<Integer, Long> provedEnds = new HashMap<>();
    db.sql(
            """
            SELECT partition_id, final_next_offset
            FROM market_data.market_data_completed_day_partitions
            WHERE trading_day = ?
            """)
        .param(finalization.tradingDay())
        .query(rs -> {
          provedEnds.put(rs.getInt(1), rs.getLong(2));
        });
    if (!expectedEnds.equals(provedEnds)) {
      throw new IllegalStateException(
          "Cannot rotate sources: Market Data completed-day partition offsets "
              + provedEnds + " != final Matching boundaries " + expectedEnds);
    }
  }

  /**
   * Executes authorized daily source retirement and topic recreation after #381 finalization and
   * #408 Market Data completed-day proof. Pass {@code null} for {@code connectBaseUrl} only in
   * focused Kafka/PG tests without a running Connect REST worker.
   */
  public static RotatedTopics rotate(
      String bootstrapServers,
      String connectBaseUrl,
      Connection maintenancePg,
      RotationRequest request) throws Exception {
    requireNonBlank(bootstrapServers, "bootstrapServers");
    Objects.requireNonNull(maintenancePg, "maintenancePg");
    Objects.requireNonNull(request, "request");

    final VerifiedFinalization finalization = request.finalization();
    final TopicContract contract = request.contract();
    requireMarketDataCompletedDayProof(maintenancePg, finalization);
    requireNonRuntimePrincipal(maintenancePg);

    final boolean manageConnect = connectBaseUrl != null && !connectBaseUrl.isBlank();
    if (manageConnect) {
      stopAndAwaitConnectors(connectBaseUrl);
      awaitReplicationSlotsInactive(maintenancePg);
    }
    final RotatedTopics rotated;
    try (Admin admin = createAdmin(bootstrapServers)) {
      requireConsumerGroupsQuiesced(admin, SESSION_CONSUMER_GROUPS);
      reverifyFinalMatchingBoundariesIfOldTopicPresent(admin, finalization, contract.topics());
      retireCompletedOutboxes(maintenancePg);
      rotated = recreateBusinessTopicsAndInitializeMatching(admin, finalization, contract);
    }
    if (manageConnect) {
      resumeAndAwaitConnectors(connectBaseUrl);
    }
    return rotated;
  }

  /**
   * Fails closed if any consumer group in {@code groupIds} currently has active members.
   * Non-existent or empty groups are treated as quiesced.
   */
  public static void requireConsumerGroupsQuiesced(Admin admin, List<String> groupIds)
      throws Exception {
    Objects.requireNonNull(admin, "admin");
    Objects.requireNonNull(groupIds, "groupIds");
    if (groupIds.isEmpty()) {
      return;
    }
    final var described = admin.describeConsumerGroups(groupIds).describedGroups();
    for (var entry : described.entrySet()) {
      final int memberCount;
      try {
        memberCount =
            entry.getValue().get(KAFKA_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS).members().size();
      } catch (ExecutionException failure) {
        if (failure.getCause() instanceof GroupIdNotFoundException) {
          continue;
        }
        throw failure;
      }
      if (memberCount > 0) {
        throw new IllegalStateException(
            "Consumer group " + entry.getKey() + " still has " + memberCount
                + " active member(s); quiesce listeners before rotating");
      }
    }
  }

  /** Pairs the verified #381 finalization proof with the target Kafka topic contract. */
  public record RotationRequest(VerifiedFinalization finalization, TopicContract contract) {
    /** Requires both finalization proof and topic contract. */
    public RotationRequest {
      Objects.requireNonNull(finalization, "finalization");
      Objects.requireNonNull(contract, "contract");
    }
  }

  /**
   * Initializes {@code matching-partition-consumer} explicitly to offset zero on verified empty
   * {@code matching.commands} partitions (#422), refusing to overwrite existing committed progress.
   */
  public static void initializeFreshMatchingGroupToZero(
      Admin admin, String commandsTopic, int partitionCount) throws Exception {
    Objects.requireNonNull(admin, "admin");
    requireNonBlank(commandsTopic, "commandsTopic");

    final List<TopicPartition> partitions = new ArrayList<>(partitionCount);
    final Map<TopicPartition, OffsetSpec> offsetReqs = new HashMap<>();
    for (int p = 0; p < partitionCount; p++) {
      final TopicPartition tp = new TopicPartition(commandsTopic, p);
      partitions.add(tp);
      offsetReqs.put(tp, OffsetSpec.latest());
    }
    final var ends =
        admin
            .listOffsets(
                offsetReqs,
                new ListOffsetsOptions(IsolationLevel.READ_COMMITTED)
                    .timeoutMs((int) KAFKA_TIMEOUT.toMillis()))
            .all()
            .get(KAFKA_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    for (TopicPartition tp : partitions) {
      if (ends.get(tp).offset() != 0L) {
        throw new IllegalStateException(
            "Refusing explicit-zero initialization: " + tp + " is not empty (end="
                + ends.get(tp).offset() + ")");
      }
    }

    final Map<TopicPartition, OffsetAndMetadata> existing = readExistingGroupOffsets(admin);
    for (TopicPartition tp : partitions) {
      if (existing.containsKey(tp)) {
        throw new IllegalStateException(
            "Refusing explicit-zero initialization: " + MATCHING_GROUP
                + " already has committed progress on " + tp + " (" + existing.get(tp).offset()
                + ")");
      }
    }

    final Map<TopicPartition, OffsetAndMetadata> zeros = new HashMap<>();
    for (TopicPartition tp : partitions) {
      zeros.put(tp, new OffsetAndMetadata(0L));
    }
    admin
        .alterConsumerGroupOffsets(MATCHING_GROUP, zeros)
        .all()
        .get(KAFKA_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
  }

  private static void requireNonRuntimePrincipal(Connection pg) {
    final boolean allowed =
        JdbcClient.create(new SingleConnectionDataSource(pg, true))
            .sql("SELECT session_user, current_user")
            .query((rs, rowNum) ->
                !rs.getString(1).endsWith("_runtime") && !rs.getString(2).endsWith("_runtime"))
            .optional()
            .orElse(false);
    if (!allowed) {
      throw new IllegalStateException(
          "Non-runtime maintenance principal is required for outbox retirement");
    }
  }

  private static void awaitReplicationSlotsInactive(Connection pg) throws Exception {
    final JdbcClient db = JdbcClient.create(new SingleConnectionDataSource(pg, true));
    final Instant deadline = Instant.now().plus(TOPIC_WAIT_TIMEOUT);
    while (Instant.now().isBefore(deadline)) {
      final long active =
          db.sql(
                  """
                  SELECT COUNT(*) FROM pg_replication_slots
                  WHERE slot_name IN (:slots) AND active = true
                  """)
              .param("slots", OUTBOX_REPLICATION_SLOTS)
              .query(Long.class)
              .single();
      if (active == 0L) {
        return;
      }
      Thread.sleep(200);
    }
    throw new IllegalStateException(
        "Debezium replication slots remained active after connector pause");
  }

  private static Admin createAdmin(String bootstrapServers) {
    final Properties props = new Properties();
    props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
    props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, (int) KAFKA_TIMEOUT.toMillis());
    props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, (int) KAFKA_TIMEOUT.toMillis());
    return Admin.create(props);
  }

  private static void reverifyFinalMatchingBoundariesIfOldTopicPresent(
      Admin admin, VerifiedFinalization finalization, KafkaTopics topics) throws Exception {
    final Set<String> existing =
        admin.listTopics().names().get(KAFKA_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    if (!existing.contains(topics.eventsTopic())) {
      return;
    }
    final TopicDescription desc =
        admin
            .describeTopics(List.of(topics.eventsTopic()))
            .allTopicNames()
            .get(KAFKA_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)
            .get(topics.eventsTopic());
    if (desc == null || !finalization.eventsTopicId().equals(desc.topicId().toString())) {
      return;
    }
    final Map<TopicPartition, OffsetSpec> req = new HashMap<>();
    final Map<Integer, Long> expected = finalization.finalMatchingLogEndOffsets();
    for (int partition : expected.keySet()) {
      req.put(new TopicPartition(topics.eventsTopic(), partition), OffsetSpec.latest());
    }
    final var ends =
        admin
            .listOffsets(
                req,
                new ListOffsetsOptions(IsolationLevel.READ_COMMITTED)
                    .timeoutMs((int) KAFKA_TIMEOUT.toMillis()))
            .all()
            .get(KAFKA_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    for (var entry : expected.entrySet()) {
      final TopicPartition tp = new TopicPartition(topics.eventsTopic(), entry.getKey());
      final long currentEnd = ends.get(tp).offset();
      if (currentEnd != entry.getValue()) {
        throw new IllegalStateException(
            "Cannot rotate sources: " + tp + " advanced after finalization (" + currentEnd
                + " != " + entry.getValue() + ")");
      }
    }
  }

  private static void retireCompletedOutboxes(Connection pg) {
    final var ds = new SingleConnectionDataSource(pg, true);
    final JdbcClient db = JdbcClient.create(ds);
    new TransactionTemplate(new DataSourceTransactionManager(ds)).executeWithoutResult(status -> {
      db.sql(
              """
              DELETE FROM risk_service.outbox
              WHERE command_id IN (SELECT command_id FROM risk_service.cdc_delivery_observation)
              """)
          .update();
      if (db.sql("SELECT COUNT(*) FROM risk_service.outbox").query(Long.class).single() > 0L) {
        throw new IllegalStateException(
            "Unobserved risk_service.outbox rows remain; aborting outbox retirement");
      }
      db.sql(
              """
              DELETE FROM account_service.outbox
              WHERE event_id::text IN (SELECT event_id FROM query_service.projection_inbox)
              """)
          .update();
      if (db.sql("SELECT COUNT(*) FROM account_service.outbox").query(Long.class).single() > 0L) {
        throw new IllegalStateException(
            "Unprojected account_service.outbox rows remain; aborting outbox retirement");
      }
    });
  }

  private static RotatedTopics recreateBusinessTopicsAndInitializeMatching(
      Admin admin, VerifiedFinalization finalization, TopicContract contract)
      throws Exception {
    final KafkaTopics topics = contract.topics();
    final Map<String, String> oldTopicIds =
        Map.of(
            topics.commandsTopic(), finalization.commandsTopicId(),
            topics.eventsTopic(), finalization.eventsTopicId(),
            topics.accountLifecycleTopic(), finalization.accountLifecycleTopicId());
    final List<String> names =
        List.of(topics.commandsTopic(), topics.eventsTopic(), topics.accountLifecycleTopic());

    deleteOldTopicsAndWait(admin, oldTopicIds);
    clearRetiredMatchingGroupOffsets(admin, topics.commandsTopic(), contract.partitionCount());
    createMissingBusinessTopics(admin, names, contract);
    final Map<String, TopicDescription> created = awaitDistinctTopicIds(admin, oldTopicIds);
    initializeFreshMatchingGroupToZero(admin, topics.commandsTopic(), contract.partitionCount());
    return new RotatedTopics(
        created.get(topics.commandsTopic()).topicId().toString(),
        created.get(topics.eventsTopic()).topicId().toString(),
        created.get(topics.accountLifecycleTopic()).topicId().toString());
  }

  private static void deleteOldTopicsAndWait(Admin admin, Map<String, String> oldTopicIds)
      throws Exception {
    final Set<String> existing =
        admin.listTopics().names().get(KAFKA_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    final List<String> present =
        oldTopicIds.keySet().stream().filter(existing::contains).toList();
    if (present.isEmpty()) {
      return;
    }
    final Map<String, TopicDescription> described =
        admin
            .describeTopics(present)
            .allTopicNames()
            .get(KAFKA_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    final List<String> toDelete = new ArrayList<>();
    for (String topic : present) {
      final TopicDescription desc = described.get(topic);
      if (desc != null && oldTopicIds.get(topic).equals(desc.topicId().toString())) {
        toDelete.add(topic);
      }
    }
    if (toDelete.isEmpty()) {
      return;
    }
    admin.deleteTopics(toDelete).all().get(KAFKA_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    final Instant deadline = Instant.now().plus(TOPIC_WAIT_TIMEOUT);
    while (Instant.now().isBefore(deadline)) {
      final Set<String> remaining =
          admin.listTopics().names().get(KAFKA_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
      if (toDelete.stream().noneMatch(remaining::contains)) {
        return;
      }
      Thread.sleep(200);
    }
    throw new IllegalStateException("Timed out waiting for business topic deletion: " + toDelete);
  }

  private static void clearRetiredMatchingGroupOffsets(
      Admin admin, String commandsTopic, int partitionCount) throws Exception {
    final Map<TopicPartition, OffsetAndMetadata> existing = readExistingGroupOffsets(admin);
    final Set<TopicPartition> toClear = new HashSet<>();
    for (int p = 0; p < partitionCount; p++) {
      final TopicPartition tp = new TopicPartition(commandsTopic, p);
      if (existing.containsKey(tp)) {
        toClear.add(tp);
      }
    }
    if (toClear.isEmpty()) {
      return;
    }
    try {
      admin
          .deleteConsumerGroupOffsets(MATCHING_GROUP, toClear)
          .all()
          .get(KAFKA_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    } catch (ExecutionException failure) {
      if (!(failure.getCause() instanceof GroupIdNotFoundException)
          && !(failure.getCause() instanceof UnknownTopicOrPartitionException)) {
        throw failure;
      }
    }
  }

  private static void createMissingBusinessTopics(
      Admin admin, List<String> names, TopicContract contract) throws Exception {
    final Map<String, String> configs =
        Map.of(
            "cleanup.policy", "delete",
            "min.insync.replicas", Integer.toString(contract.minInSyncReplicas()),
            "unclean.leader.election.enable", "false");
    final Instant deadline = Instant.now().plus(TOPIC_WAIT_TIMEOUT);
    while (true) {
      final Set<String> existing =
          admin.listTopics().names().get(KAFKA_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
      final List<NewTopic> specs =
          names.stream()
              .filter(name -> !existing.contains(name))
              .map(
                  name ->
                      new NewTopic(name, contract.partitionCount(), contract.replicationFactor())
                          .configs(configs))
              .toList();
      if (specs.isEmpty()) {
        return;
      }
      try {
        admin.createTopics(specs).all().get(KAFKA_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        return;
      } catch (ExecutionException failure) {
        if (!Instant.now().isBefore(deadline)) {
          throw failure;
        }
        Thread.sleep(300);
      }
    }
  }

  private static Map<String, TopicDescription> awaitDistinctTopicIds(
      Admin admin, Map<String, String> oldTopicIds) throws Exception {
    final List<String> names = List.copyOf(oldTopicIds.keySet());
    final Instant deadline = Instant.now().plus(TOPIC_WAIT_TIMEOUT);
    while (Instant.now().isBefore(deadline)) {
      try {
        final Map<String, TopicDescription> described =
            admin
                .describeTopics(names)
                .allTopicNames()
                .get(KAFKA_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        boolean allDistinct = true;
        for (var entry : oldTopicIds.entrySet()) {
          final TopicDescription desc = described.get(entry.getKey());
          final Uuid id = desc == null ? null : desc.topicId();
          if (id == null || Uuid.ZERO_UUID.equals(id) || entry.getValue().equals(id.toString())) {
            allDistinct = false;
            break;
          }
        }
        if (allDistinct) {
          return described;
        }
      } catch (ExecutionException retryable) {
        // Metadata propagation after topic recreation.
      }
      Thread.sleep(200);
    }
    throw new IllegalStateException(
        "Recreated business topics did not expose fresh distinct topic IDs before deadline");
  }

  private static Map<TopicPartition, OffsetAndMetadata> readExistingGroupOffsets(Admin admin)
      throws Exception {
    try {
      return admin
          .listConsumerGroupOffsets(
              Map.of(MATCHING_GROUP, new ListConsumerGroupOffsetsSpec()),
              new ListConsumerGroupOffsetsOptions()
                  .requireStable(true)
                  .timeoutMs((int) KAFKA_TIMEOUT.toMillis()))
          .partitionsToOffsetAndMetadata(MATCHING_GROUP)
          .get(KAFKA_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    } catch (ExecutionException failure) {
      if (failure.getCause() instanceof GroupIdNotFoundException) {
        return Map.of();
      }
      throw failure;
    }
  }

  private static void stopAndAwaitConnectors(String connectBaseUrl) throws Exception {
    try (HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()) {
      for (String connector : OUTBOX_CONNECTORS) {
        connectPut(http, connectBaseUrl + "/connectors/" + connector + "/stop");
        awaitConnectorStopped(http, connectBaseUrl, connector);
      }
    }
  }

  private static void resumeAndAwaitConnectors(String connectBaseUrl) throws Exception {
    try (HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()) {
      for (String connector : OUTBOX_CONNECTORS) {
        connectPut(http, connectBaseUrl + "/connectors/" + connector + "/resume");
        awaitConnectorState(http, connectBaseUrl, connector, "RUNNING");
      }
    }
  }

  private static void awaitConnectorStopped(
      HttpClient http, String connectBaseUrl, String connector) throws Exception {
    final Instant deadline = Instant.now().plusSeconds(60);
    while (Instant.now().isBefore(deadline)) {
      final HttpResponse<String> response =
          http.send(
              HttpRequest.newBuilder(
                      URI.create(connectBaseUrl + "/connectors/" + connector + "/status"))
                  .timeout(Duration.ofSeconds(10))
                  .GET()
                  .build(),
              HttpResponse.BodyHandlers.ofString());
      if (response.statusCode() == 200) {
        final JsonNode root = JSON.readTree(response.body());
        if ("STOPPED".equals(root.path("connector").path("state").asString())
            && root.path("tasks").isArray()
            && root.path("tasks").isEmpty()) {
          return;
        }
      }
      Thread.sleep(250);
    }
    throw new IllegalStateException(
        "Connector " + connector + " did not reach STOPPED with zero tasks before deadline");
  }

  private static void connectPut(HttpClient http, String url) throws Exception {
    final HttpResponse<String> response =
        http.send(
            HttpRequest.newBuilder(URI.create(url))
                .timeout(Duration.ofSeconds(10))
                .PUT(HttpRequest.BodyPublishers.noBody())
                .build(),
            HttpResponse.BodyHandlers.ofString());
    if (response.statusCode() < 200 || response.statusCode() >= 300) {
      throw new IllegalStateException(
          "Connect PUT " + url + " failed with HTTP " + response.statusCode());
    }
  }

  private static void awaitConnectorState(
      HttpClient http, String connectBaseUrl, String connector, String expected) throws Exception {
    final Instant deadline = Instant.now().plusSeconds(60);
    while (Instant.now().isBefore(deadline)) {
      final HttpResponse<String> response =
          http.send(
              HttpRequest.newBuilder(
                      URI.create(connectBaseUrl + "/connectors/" + connector + "/status"))
                  .timeout(Duration.ofSeconds(10))
                  .GET()
                  .build(),
              HttpResponse.BodyHandlers.ofString());
      if (response.statusCode() == 200) {
        final JsonNode root = JSON.readTree(response.body());
        final boolean connectorMatches =
            expected.equals(root.path("connector").path("state").asString());
        boolean tasksMatch = root.path("tasks").isArray() && !root.path("tasks").isEmpty();
        for (JsonNode task : root.path("tasks")) {
          tasksMatch &= expected.equals(task.path("state").asString());
        }
        if (connectorMatches && tasksMatch) {
          return;
        }
      }
      Thread.sleep(250);
    }
    throw new IllegalStateException(
        "Connector " + connector + " did not reach " + expected + " before deadline");
  }

  private static String requireNonBlank(String value, String name) {
    if (value == null || value.isBlank()) {
      throw new IllegalArgumentException(name + " must not be blank");
    }
    return value;
  }
}
