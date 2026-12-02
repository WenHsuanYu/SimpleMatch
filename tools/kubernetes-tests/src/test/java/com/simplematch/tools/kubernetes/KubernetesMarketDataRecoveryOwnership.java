package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Restricts every pressure-recovery observation to the immutable disposable cluster identity. */
final class KubernetesMarketDataRecoveryOwnership {
  private static final String PROJECTION = "market-data-projection";
  private static final String CONNECT = "market-data-connect";
  private static final String CRITICAL_CONNECT = "kafka-connect";
  private static final List<String> CONNECT_IDENTITY = List.of(
      "GROUP_ID", "CONFIG_STORAGE_TOPIC", "OFFSET_STORAGE_TOPIC", "STATUS_STORAGE_TOPIC",
      "CONNECT_CONFIG_STORAGE_REPLICATION_FACTOR",
      "CONNECT_OFFSET_STORAGE_REPLICATION_FACTOR",
      "CONNECT_STATUS_STORAGE_REPLICATION_FACTOR");
  private final KubernetesScenarioTarget target;
  private final KubernetesOwnership ownership;
  private final ObjectMapper json = new ObjectMapper();

  KubernetesMarketDataRecoveryOwnership(
      KubernetesScenarioTarget target, KubernetesOwnership ownership) {
    this.target = target;
    this.ownership = ownership;
  }

  void requireNamespace() throws Exception {
    final var namespace =
        target.client().read("get", "namespace", target.namespace(), "-o", "json");
    requireOwned(namespace);
    assertEquals(ownership.namespaceUid(), namespace.path("metadata").path("uid").asText());
  }

  void requireOwned(JsonNode object) {
    assertEquals(
        target.run().runId(),
        object.path("metadata").path("labels").path(OwnedNamespace.OWNER_LABEL).asText());
    assertFalse(object.path("metadata").path("uid").asText().isBlank());
  }

  JsonNode deployment(String name) throws Exception {
    requireNamespace();
    final var result = target.client().read("get", "deployment", name, "-o", "json");
    requireOwned(result);
    if (PROJECTION.equals(name)) {
      final String image = target.replacements().get("simplematch/" + PROJECTION + ":local");
      assertTrue(image != null && !image.isBlank(), "Projection image is not locked to the run");
      final var containers = result.path("spec").path("template").path("spec").path("containers");
      final var images = new ArrayList<String>();
      for (var container : containers) {
        if (PROJECTION.equals(container.path("name").asText())) {
          images.add(container.path("image").asText());
        }
      }
      assertEquals(List.of(image), images, "Projection deployment differs from the run image");
    }
    return result;
  }

  List<JsonNode> pods(String workload) throws Exception {
    final var result = new ArrayList<JsonNode>();
    for (var pod :
        target
            .client()
            .read("get", "pods", "-l", "app.kubernetes.io/name=" + workload, "-o", "json")
            .required("items")) {
      requireOwned(pod);
      result.add(pod);
    }
    return List.copyOf(result);
  }

  List<String> connectPods() throws Exception {
    requireNamespace();
    final var pods = pods(CONNECT);
    assertEquals(deployment(CONNECT).path("spec").path("replicas").asInt(-1), pods.size());
    assertEquals(2, pods.size(), "Expected both Market Data Connect workers");
    return pods.stream().map(pod -> pod.path("metadata").path("name").asText()).toList();
  }

  /** Checks actual deployed Connect worker isolation, not merely the two Deployment names. */
  void requireConnectIsolation() throws Exception {
    requireNamespace();
    final var marketDeployment = deployment(CONNECT);
    final var criticalDeployment = deployment(CRITICAL_CONNECT);
    final var market = environment(marketDeployment.at("/spec/template/spec/containers"), CONNECT);
    final var critical =
        environment(criticalDeployment.at("/spec/template/spec/containers"), CRITICAL_CONNECT);
    KubernetesMarketDataConnectPolicy.requireSeparatedConnectWorkers(market, critical);
    for (var worker : List.of(
        new Worker(CONNECT, marketDeployment, market),
        new Worker(CRITICAL_CONNECT, criticalDeployment, critical))) {
      final var instances = pods(worker.name());
      assertEquals(worker.deployment().at("/spec/replicas").asInt(-1), instances.size());
      assertFalse(instances.isEmpty(), "Connect worker group must have at least one Pod");
      for (var pod : instances) {
        KubernetesMarketDataConnectPolicy.requireReadyWorker(pod, worker.name());
        assertEquals(worker.environment(),
            environment(pod.at("/spec/containers"), worker.name()),
            "Active Connect Pod identity differs from its run-owned Deployment");
      }
    }
  }

  private static JsonNode environment(JsonNode containers, String name) {
    assertTrue(containers.isArray(), "Missing Connect Pod container spec");
    final var matches = new ArrayList<JsonNode>();
    for (var container : containers) {
      if (name.equals(container.path("name").asText())) {
        matches.add(container);
      }
    }
    assertEquals(1, matches.size(), "Connect worker must have one named container");
    final Map<String, String> values = new HashMap<>();
    for (var entry : matches.getFirst().path("env")) {
      final String key = entry.path("name").asText();
      if (CONNECT_IDENTITY.contains(key)) {
        assertTrue(values.putIfAbsent(key, entry.path("value").asText()) == null,
            "Duplicate Connect identity environment field: " + key);
      }
    }
    final var mapper = new ObjectMapper();
    return mapper.valueToTree(values);
  }

  private record Worker(String name, JsonNode deployment, JsonNode environment) {}

  String broker() throws Exception {
    requireNamespace();
    final var brokers =
        pods("kafka").stream()
            .filter(
                pod ->
                    "broker"
                        .equals(
                            pod.path("metadata")
                                .path("labels")
                                .path("app.kubernetes.io/component")
                                .asText()))
            .toList();
    assertEquals(3, brokers.size());
    return brokers.getFirst().path("metadata").path("name").asText();
  }

  void save(String phase, Object facts) throws Exception {
    Files.write(
        target.run().evidence().resolve("market-data-pressure-" + phase + ".json"),
        json.writeValueAsBytes(facts));
  }
}
