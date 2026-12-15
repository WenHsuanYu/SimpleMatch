package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.simplematch.marketreference.MatchingTopologyProfile;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/** Rebuilds only Query-owned projections from immutable Kafka input within the original run. */
final class KubernetesQueryReplay {
  private static final String WORKLOAD = "query-service";
  private static final String OPERATOR_SECRET = "query-replay-operator";
  private static final String MATCHING = "matching.events";
  private static final String ACCOUNT = "account.lifecycle";
  private static final Map<Integer, Long> EMPTY_NEXTS =
      Map.of(0, 0L, 1, 0L, 2, 0L, 3, 0L, 4, 0L);
  private static final int OFFSET_RESET_ATTEMPTS = 3;
  private static final Duration REPLAY_BUDGET = Duration.ofMinutes(5);
  private static final String SOURCE_CHECKPOINTS =
      """
      SELECT COALESCE(json_agg(json_build_object(
        'topic', source_topic, 'partition', partition_id, 'offset', last_processed_offset,
        'state', recovery_state, 'sourceTopicId', source_topic_id)
        ORDER BY source_topic, partition_id), '[]'::json)::text
      FROM query_service.projection_checkpoint
      WHERE source_topic IN ('matching.events', 'account.lifecycle');
      """;
  private final KubernetesBusinessEnvironment.PublicOrder context;
  private final KubernetesMatchingEvents events;
  private final MatchingTopologyProfile profile;
  private final KubernetesScenarioTarget target;
  private final ObjectMapper json = new ObjectMapper();
  private final Path evidence;
  private final String deploymentUid;
  private final String kafkaUid;
  private final JsonNode originalEnvironment;
  private final String operatorToken;

  KubernetesQueryReplay(KubernetesBusinessEnvironment.PublicOrder context,
      KubernetesMatchingEvents events) throws Exception {
    this.context = context;
    this.events = java.util.Objects.requireNonNull(events);
    profile = KubernetesExpectedTopology.from(context);
    target = context.target();
    evidence = Files.createDirectory(target.run().evidence().resolve("query-replay"));
    final var deployment = deployment();
    deploymentUid = deployment.path("metadata").path("uid").asText();
    assertFalse(deploymentUid.isBlank());
    assertEquals(1, deployment.path("spec").path("replicas").asInt(-1));
    assertEquals(1, deployment.path("status").path("readyReplicas").asInt(-1));
    originalEnvironment = deployment.at("/spec/template/spec/containers/0/env").deepCopy();
    assertTrue(originalEnvironment.isArray(), "Query deployment has no canonical environment");
    for (var variable : originalEnvironment) {
      assertFalse("SIMPLEMATCH_QUERY_SERVICE_REBUILD_HTTP_ENABLED".equals(
          variable.path("name").asText()), "Query rebuild adapter was already enabled");
      assertFalse("SIMPLEMATCH_QUERY_SERVICE_REBUILD_OPERATOR_TOKEN".equals(
          variable.path("name").asText()), "Query rebuild operator was already configured");
    }
    final var broker = target.client().read("get", "pod", "kafka-0", "-o", "json");
    assertEquals(target.run().runId(), broker.path("metadata").path("labels")
        .path(OwnedNamespace.OWNER_LABEL).asText());
    kafkaUid = broker.path("metadata").path("uid").asText();
    assertFalse(kafkaUid.isBlank());
    final byte[] random = new byte[32];
    new SecureRandom().nextBytes(random);
    operatorToken = Base64.getUrlEncoder().withoutPadding().encodeToString(random);
    assertFalse(operatorToken.equals(context.queryCredentials().readerToken()));
    assertFalse(operatorToken.equals(context.queryCredentials().operationsToken()));
  }

  void verify(KubernetesQueryBusinessRead business, KubernetesQueryExecution execution)
      throws Exception {
    final var matching = KubernetesUnifiedSourceCompletenessOracle.visibleBoundary(
        events::positions, events::eventPage);
    final var accountStart = EMPTY_NEXTS;
    requireAccountOffsets("-2", accountStart);
    final var accountEnd = settledAccountNexts();
    requireAccountOffsets("-1", accountEnd);
    final var expectedNexts = Map.of(MATCHING, matching.nexts(), ACCOUNT, accountEnd);
    try (var temporary = new TemporaryAdapter()) {
      temporary.enable();
      resetProjection();
      assertResetCleared(execution, matching.topicId());
      awaitInactiveAccountGroup();
      // Matching seeks from its reset PG pins; the Kafka group must not authorize that replay.
      resetAccountGroup();
      client().run("", "rollout", "restart", "deployment/" + WORKLOAD);
      client().execute("", REPLAY_BUDGET, "rollout", "status", "deployment/" + WORKLOAD,
          "--timeout=300s").checked();
      awaitAccountCaughtUp(accountEnd);
      verifySourceCheckpoints(expectedNexts, matching.topicId());
      business.replayed("replayed-with-operator");
      execution.replayed("cross-replayed-with-operator");
    }
    matching.requireUnchanged(events.positions());
    business.replayed();
    execution.replayed();
  }

  private void resetProjection() throws Exception {
    try (var forward = client().forward("service/" + WORKLOAD, 8086,
        evidence.resolve("operator-forward.log"));
        var http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build()) {
      final String path = "http://127.0.0.1:" + forward.port() + "/internal/query/rebuild";
      for (String unauthorized : List.of(context.queryCredentials().readerToken(),
          context.queryCredentials().operationsToken())) {
        assertEquals(401, post(http, path, unauthorized).statusCode(),
            "a Query reader or operations bearer authorized the independent projection reset");
      }
      final var response = post(http, path, operatorToken);
      assertEquals(200, response.statusCode(), "independent Query rebuild was not authorized");
      final var result = json.readTree(response.body());
      assertEquals("RESET_COMPLETE", result.path("status").asText());
    }
  }

  private static HttpResponse<String> post(HttpClient http, String url, String token)
      throws Exception {
    final var request = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(20))
        .header("X-SimpleMatch-Query-Token", token)
        .POST(HttpRequest.BodyPublishers.noBody()).build();
    return http.send(request, HttpResponse.BodyHandlers.ofString());
  }

  private void assertResetCleared(KubernetesQueryExecution execution, String topicId)
      throws Exception {
    final var postgres = new KubernetesPostgres(target);
    final String count =
        postgres
            .execute(
                """
                SELECT count(*) FROM query_service.execution_read_model
                WHERE order_id = :'order_id';
                """,
                Map.of("order_id", execution.buyOrderId()))
            .strip();
    assertEquals("0", count,
        "Query reset must clear execution rows before replay is allowed to start");
    final String orders =
        postgres
            .execute(
                """
                SELECT count(*) FROM query_service.order_read_model
                WHERE order_id = :'order_id';
                """,
                Map.of("order_id", execution.buyOrderId()))
            .strip();
    assertEquals("0", orders,
        "Query reset must clear order rows before replay is allowed to start");
    assertTrue(checkpointsMatch(json.readTree(postgres.execute(SOURCE_CHECKPOINTS, Map.of())),
        Map.of(MATCHING, EMPTY_NEXTS, ACCOUNT, EMPTY_NEXTS), topicId),
        "Query reset must retain the five Matching topic pins at their empty positions");
  }

  private void awaitInactiveAccountGroup() throws Exception {
    final var budget = OperationBudget.start(Duration.ofSeconds(45));
    while (true) {
      budget.remaining();
      requireBroker();
      final String status = client().execute("", budget.remaining(Duration.ofSeconds(10)),
          "exec", "kafka-0", "-c", "kafka", "--",
          "/opt/kafka/bin/kafka-consumer-groups.sh",
          "--bootstrap-server", "kafka:9092", "--group", "query-service-account-lifecycle",
          "--describe", "--state").checked();
      if (Pattern.compile("(?m)^\\s*query-service-account-lifecycle"
          + "\\s+.*\\bEmpty\\s+0\\s*$").matcher(status).find()) {
        return;
      }
      Thread.sleep(budget.remaining(Duration.ofMillis(300)));
    }
  }

  private void verifySourceCheckpoints(Map<String, Map<Integer, Long>> end, String topicId)
      throws Exception {
    final var postgres = new KubernetesPostgres(target);
    postgres.await(SOURCE_CHECKPOINTS, Map.of(),
        rows -> checkpointsMatch(rows, end, topicId), REPLAY_BUDGET);
  }

  static boolean checkpointsMatch(JsonNode result, Map<String, Map<Integer, Long>> end,
      String topicId) {
    if (!result.isArray() || !end.keySet().equals(java.util.Set.of(MATCHING, ACCOUNT))
        || end.values().stream().anyMatch(nexts ->
            !nexts.keySet().equals(java.util.Set.of(0, 1, 2, 3, 4)))) {
      return false;
    }
    final var seen = new HashSet<String>();
    for (var row : result) {
      final String topic = row.path("topic").asText();
      final int partition = row.path("partition").asInt(-1);
      if (!end.containsKey(topic) || !end.get(topic).containsKey(partition)
          || !row.path("partition").isIntegralNumber()
          || !row.path("partition").canConvertToInt()
          || !seen.add(topic + ":" + partition) || !"READY".equals(row.path("state").asText())
          || !row.path("offset").isIntegralNumber() || !row.path("offset").canConvertToLong()
          || row.path("offset").asLong() != end.get(topic).get(partition) - 1L) {
        return false;
      }
      if (MATCHING.equals(topic) && !topicId.equals(row.path("sourceTopicId").asText())) {
        return false;
      }
      if (ACCOUNT.equals(topic) && end.get(topic).get(partition) == 0L) {
        return false;
      }
    }
    for (String topic : List.of(MATCHING, ACCOUNT)) {
      for (var expected : end.get(topic).entrySet()) {
        if ((MATCHING.equals(topic) || expected.getValue() > 0L)
            && !seen.contains(topic + ":" + expected.getKey())) {
          return false;
        }
      }
    }
    return true;
  }

  private Map<Integer, Long> settledAccountNexts() throws Exception {
    final var rows = json.readTree(new KubernetesPostgres(target)
        .execute(SOURCE_CHECKPOINTS, Map.of()));
    assertTrue(rows.isArray());
    final var nexts = new HashMap<>(EMPTY_NEXTS);
    for (var row : rows) {
      if (ACCOUNT.equals(row.path("topic").asText())) {
        final int partition = row.path("partition").asInt(-1);
        final long offset = row.path("offset").asLong(-1);
        assertTrue(nexts.getOrDefault(partition, -1L) == 0L && offset >= 0L
            && "READY".equals(row.path("state").asText()),
            "Account replay requires valid settled checkpoints");
        nexts.put(partition, Math.incrementExact(offset));
      }
    }
    return Map.copyOf(nexts);
  }

  private void requireAccountOffsets(String time, Map<Integer, Long> expected) throws Exception {
    requireBroker();
    final var output = client().execute("", Duration.ofSeconds(30), "exec", "kafka-0",
        "-c", "kafka", "--", "/opt/kafka/bin/kafka-get-offsets.sh",
        "--bootstrap-server", "kafka:9092", "--topic", ACCOUNT, "--time", time).checked();
    assertEquals(expected.entrySet().stream()
            .map(entry -> ACCOUNT + ":" + entry.getKey() + ":" + entry.getValue())
            .sorted().toList(),
        output.lines().filter(line -> !line.isBlank()).sorted().toList(),
        "Fresh Account replay source must match the complete expected boundary");
  }

  private void resetAccountGroup() throws Exception {
    final String group = "query-service-account-lifecycle";
    // The fresh source starts at zero. All attempts target that fixed boundary;
    // only independent committed-offset readback establishes reset success.
    for (int attempt = 1; attempt <= OFFSET_RESET_ATTEMPTS; attempt++) {
      requireBroker();
      final var output = client().execute("", Duration.ofSeconds(40),
          "exec", "kafka-0", "-c", "kafka", "--",
          "/opt/kafka/bin/kafka-consumer-groups.sh",
          "--bootstrap-server", "kafka:9092", "--group", group,
          "--topic", ACCOUNT, "--reset-offsets", "--to-offset", "0", "--execute").checked();
      Files.writeString(evidence.resolve(group + "-reset-attempt-" + attempt + ".txt"),
          DiagnosticText.redact(output));
      requireBroker();
      final var groupState = client().execute("", Duration.ofSeconds(25),
          "exec", "kafka-0", "-c", "kafka", "--",
          "/opt/kafka/bin/kafka-consumer-groups.sh",
          "--bootstrap-server", "kafka:9092", "--group", group, "--describe").checked();
      Files.writeString(evidence.resolve(group + "-describe-attempt-" + attempt + ".txt"),
          DiagnosticText.redact(groupState));
      if (accountGroupAtBoundary(profile, groupState, EMPTY_NEXTS, false)) {
        return;
      }
      if (attempt < OFFSET_RESET_ATTEMPTS) {
        Thread.sleep(500);
      }
    }
    throw new IllegalStateException("Kafka reset did not establish all "
        + profile.partitionCount() + " zero offsets after "
        + OFFSET_RESET_ATTEMPTS + " bounded attempts: " + group);
  }

  private void awaitAccountCaughtUp(Map<Integer, Long> end) throws Exception {
    final var budget = OperationBudget.start(REPLAY_BUDGET);
    while (true) {
      budget.remaining();
      final String output = client().execute("", budget.remaining(Duration.ofSeconds(25)),
          "exec", "kafka-0", "-c", "kafka", "--",
          "/opt/kafka/bin/kafka-consumer-groups.sh",
          "--bootstrap-server", "kafka:9092", "--group", "query-service-account-lifecycle",
          "--describe").checked();
      Files.writeString(evidence.resolve("query-service-account-lifecycle-status.txt"),
          DiagnosticText.redact(output));
      if (accountGroupAtBoundary(profile, output, end, true)) {
        return;
      }
      Thread.sleep(budget.remaining(Duration.ofMillis(500)));
    }
  }

  static boolean accountGroupAtBoundary(
      MatchingTopologyProfile profile, String output, Map<Integer, Long> offsets,
      boolean requireZeroLag) {
    if (offsets.size() != profile.partitionCount()) {
      return false;
    }
    final var partitions = new HashSet<Integer>();
    for (String line : output.lines().toList()) {
      final var columns = line.strip().split("\\s+", -1);
      if (columns.length < 6 || !ACCOUNT.equals(columns[1])) {
        continue;
      }
      try {
        final int partition = Integer.parseInt(columns[2]);
        final long current = Long.parseLong(columns[3]);
        if (partition < 0 || partition >= profile.partitionCount()
            || !partitions.add(partition) || !offsets.containsKey(partition)
            || current != offsets.get(partition)
            || (requireZeroLag && Long.parseLong(columns[5]) != 0L)) {
          return false;
        }
      } catch (NumberFormatException invalid) {
        return false;
      }
    }
    return partitions.size() == profile.partitionCount();
  }

  private JsonNode deployment() throws Exception {
    final var observed = client().read("get", "deployment", WORKLOAD, "-o", "json");
    assertEquals(target.run().runId(), observed.path("metadata").path("labels")
        .path(OwnedNamespace.OWNER_LABEL).asText());
    return observed;
  }

  private void requireDeploymentUid() throws Exception {
    assertEquals(deploymentUid, deployment().path("metadata").path("uid").asText(),
        "Query Deployment changed outside this replay");
  }

  private void requireBroker() throws Exception {
    final var broker = client().read("get", "pod", "kafka-0", "-o", "json");
    assertEquals(kafkaUid, broker.path("metadata").path("uid").asText());
    assertEquals(target.run().runId(), broker.path("metadata").path("labels")
        .path(OwnedNamespace.OWNER_LABEL).asText());
  }

  private KubernetesClient client() {
    return target.client();
  }

  private void awaitReplicas(int replicas) throws Exception {
    final var budget = OperationBudget.start(Duration.ofMinutes(3));
    while (true) {
      budget.remaining();
      requireDeploymentUid();
      final var deployment = deployment();
      final var pods = client().read("get", "pods", "-l",
          "app.kubernetes.io/name=query-service,"
              + OwnedNamespace.OWNER_LABEL + "=" + target.run().runId(),
          "-o", "json").required("items");
      if (deployment.path("spec").path("replicas").asInt(-1) == replicas
          && deployment.path("status").path("readyReplicas").asInt() == replicas
          && pods.size() == replicas) {
        return;
      }
      Thread.sleep(budget.remaining(Duration.ofMillis(400)));
    }
  }

  private final class TemporaryAdapter implements AutoCloseable {
    private String createdSecretUid;
    private boolean scaled;
    private boolean environmentChanged;

    void enable() throws Exception {
      requireDeploymentUid();
      final var secret = KubernetesDocuments.data("Secret", OPERATOR_SECRET,
          Map.of("SIMPLEMATCH_QUERY_SERVICE_REBUILD_OPERATOR_TOKEN", operatorToken));
      target.create(secret);
      createdSecretUid = client().read("get", "secret", OPERATOR_SECRET, "-o", "json")
          .path("metadata").path("uid").asText();
      assertFalse(createdSecretUid.isBlank());
      scaled = true;
      client().run("", "scale", "deployment/" + WORKLOAD, "--replicas=0");
      target.awaitNoPods(WORKLOAD);
      final var vars = List.of(
          Map.of("name", "SIMPLEMATCH_QUERY_SERVICE_REBUILD_HTTP_ENABLED", "value", "true"),
          Map.of("name", "SIMPLEMATCH_QUERY_SERVICE_REBUILD_OPERATOR_TOKEN",
              "valueFrom", Map.of("secretKeyRef", Map.of("name", OPERATOR_SECRET,
                  "key", "SIMPLEMATCH_QUERY_SERVICE_REBUILD_OPERATOR_TOKEN"))));
      final var operations = new ArrayList<Map<String, Object>>();
      for (var value : vars) {
        operations.add(Map.of("op", "add", "path",
            "/spec/template/spec/containers/0/env/-", "value", value));
      }
      environmentChanged = true;
      client().run("", "patch", "deployment", WORKLOAD, "--type=json",
          "--patch", json.writeValueAsString(operations));
      client().run("", "scale", "deployment/" + WORKLOAD, "--replicas=1");
      client().execute("", Duration.ofMinutes(3), "rollout", "status",
          "deployment/" + WORKLOAD, "--timeout=180s").checked();
      awaitReplicas(1);
    }

    @Override
    public void close() throws Exception {
      if (scaled) {
        requireDeploymentUid();
        client().run("", "scale", "deployment/" + WORKLOAD, "--replicas=0");
        target.awaitNoPods(WORKLOAD);
      }
      if (environmentChanged) {
        requireDeploymentUid();
        final var patch = List.of(Map.of("op", "replace",
            "path", "/spec/template/spec/containers/0/env", "value", originalEnvironment));
        client().run("", "patch", "deployment", WORKLOAD, "--type=json",
            "--patch", json.writeValueAsString(patch));
        assertEquals(originalEnvironment, deployment().at("/spec/template/spec/containers/0/env"),
            "Query rebuild operator environment remained after restoration");
      }
      if (scaled) {
        client().run("", "scale", "deployment/" + WORKLOAD, "--replicas=1");
        client().execute("", Duration.ofMinutes(3), "rollout", "status",
            "deployment/" + WORKLOAD, "--timeout=180s").checked();
        awaitReplicas(1);
      }
      if (createdSecretUid != null) {
        final var current = client().read("get", "secret", OPERATOR_SECRET, "-o", "json");
        assertEquals(target.run().runId(), current.path("metadata").path("labels")
            .path(OwnedNamespace.OWNER_LABEL).asText());
        assertEquals(createdSecretUid, current.path("metadata").path("uid").asText());
        client().run("", "delete", "secret", OPERATOR_SECRET, "--wait=true");
      }
    }
  }
}
