package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;

/** Observes exact two-worker Debezium state, configuration and durable connector offsets. */
final class KubernetesMarketDataRecoveryConnector {
  private static final String CONNECT = "market-data-connect";
  private static final String ORIGINAL = "market-data-projection-outbox";
  private static final String PUBLICATION = "dbz_market_data_projection_outbox";
  private static final String OUTBOX = "market_data_projection.market_data_events_outbox";
  private static final Duration COMMAND = Duration.ofSeconds(30);
  static final List<String> CAPTURE_FIELDS =
      List.of(
          "name",
          "connector.class",
          "tasks.max",
          "topic.prefix",
          "slot.name",
          "plugin.name",
          "publication.name",
          "publication.autocreate.mode",
          "table.include.list",
          "snapshot.mode",
          "key.converter",
          "value.converter",
          "transforms",
          "transforms.outbox.type",
          "transforms.outbox.route.by.field",
          "transforms.outbox.route.topic.replacement",
          "transforms.outbox.table.field.event.id",
          "transforms.outbox.table.field.event.key",
          "transforms.outbox.table.field.event.payload");
  private final KubernetesScenarioTarget target;
  private final KubernetesMarketDataRecoveryOwnership owner;
  private final ObjectMapper json = new ObjectMapper();

  KubernetesMarketDataRecoveryConnector(
      KubernetesScenarioTarget target, KubernetesMarketDataRecoveryOwnership owner) {
    this.target = target;
    this.owner = owner;
  }

  BoundedCommand.Result connectRest(String pod, String method, String path, String body)
      throws Exception {
    final var args =
        new ArrayList<>(
            List.of(
                "exec",
                "-i",
                pod,
                "--",
                "curl",
                "--fail-with-body",
                "--silent",
                "--show-error",
                "--connect-timeout",
                "5",
                "--max-time",
                "20",
                "--request",
                method,
                "--header",
                "Content-Type: application/json"));
    if ("POST".equals(method)) {
      args.addAll(List.of("--data-binary", "@-"));
    }
    args.add("http://localhost:8083" + path);
    return target.client().execute(body, COMMAND, args.toArray(String[]::new));
  }

  JsonNode rest(String pod, String method, String name, String suffix, String body)
      throws Exception {
    final String output = connectRest(pod, method, "/connectors/" + name + suffix, body).checked();
    return output.isBlank() ? json.nullNode() : json.readTree(output);
  }

  JsonNode captureConfig(String pod, String name) throws Exception {
    final var response = rest(pod, "GET", name, "/config", "");
    // Retain only explicit non-credential capture contract fields.
    final var selected = json.createObjectNode();
    for (String field : CAPTURE_FIELDS) {
      if (response.has(field)) {
        selected.set(field, response.get(field));
      }
    }
    return selected;
  }

  void requireCaptureIdentity(
      JsonNode configuration, String name, String prefix, String snapshotMode) {
    assertEquals(name, configuration.path("slot.name").asText());
    assertEquals(prefix, configuration.path("topic.prefix").asText());
    assertEquals(PUBLICATION, configuration.path("publication.name").asText());
    assertEquals(OUTBOX, configuration.path("table.include.list").asText());
    assertEquals(snapshotMode, configuration.path("snapshot.mode").asText());
    assertEquals("1", configuration.path("tasks.max").asText());
  }

  JsonNode offsets(String pod, String name) throws Exception {
    return rest(pod, "GET", name, "/offsets", "").required("offsets");
  }

  void requireCheckpoint(JsonNode checkpoint, String prefix) {
    assertTrue(checkpoint.isArray() && checkpoint.size() == 1);
    assertEquals(prefix, checkpoint.get(0).path("partition").path("server").asText());
    final var offset = checkpoint.get(0).path("offset");
    assertTrue(offset.path("lsn_proc").asLong(-1) > 0 && offset.path("lsn_commit").asLong(-1) > 0);
    assertFalse(
        offset.path("snapshot").asBoolean(false), "Snapshot offset is not a streaming checkpoint");
  }

  boolean stopped() throws Exception {
    for (String pod : owner.connectPods()) {
      final var status = rest(pod, "GET", ORIGINAL, "/status", "");
      if (!"STOPPED".equals(status.path("connector").path("state").asText())
          || !status.path("tasks").isArray()
          || !status.path("tasks").isEmpty()) {
        return false;
      }
    }
    return true;
  }

  boolean running(String name) throws Exception {
    String taskOwner = null;
    final var addresses = new HashSet<String>();
    for (var pod : owner.pods(CONNECT)) {
      final String address = pod.path("status").path("podIP").asText();
      assertFalse(address.isBlank());
      addresses.add(address + ":8083");
    }
    for (String pod : owner.connectPods()) {
      final var status = rest(pod, "GET", name, "/status", "");
      final var tasks = status.path("tasks");
      if (!"RUNNING".equals(status.path("connector").path("state").asText())
          || tasks.size() != 1
          || !"RUNNING".equals(tasks.get(0).path("state").asText())) {
        return false;
      }
      final String worker = tasks.get(0).path("worker_id").asText();
      if (!addresses.contains(worker) || (taskOwner != null && !taskOwner.equals(worker))) {
        return false;
      }
      taskOwner = worker;
    }
    return true;
  }
}
