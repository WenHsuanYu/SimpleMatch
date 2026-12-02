package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;

/** Pure validation of independent durable Connect identities and live ready workers. */
final class KubernetesMarketDataConnectPolicy {
  private static final List<String> CONNECT_IDENTITY = List.of(
      "GROUP_ID", "CONFIG_STORAGE_TOPIC", "OFFSET_STORAGE_TOPIC", "STATUS_STORAGE_TOPIC",
      "CONNECT_CONFIG_STORAGE_REPLICATION_FACTOR",
      "CONNECT_OFFSET_STORAGE_REPLICATION_FACTOR",
      "CONNECT_STATUS_STORAGE_REPLICATION_FACTOR");

  private KubernetesMarketDataConnectPolicy() {}

  static void requireReadyWorker(JsonNode pod, String name) {
    assertEquals("Running", pod.at("/status/phase").asText(),
        "Connect worker Pod must be running");
    assertTrue(!pod.at("/metadata/uid").asText().isBlank()
            && !pod.path("metadata").hasNonNull("deletionTimestamp"),
        "Connect worker Pod identity is missing or terminating");
    final var statuses = pod.at("/status/containerStatuses");
    assertTrue(statuses.isArray(), "Missing Connect worker runtime status");
    final var selected = new ArrayList<JsonNode>();
    for (var status : statuses) {
      if (name.equals(status.path("name").asText())) {
        selected.add(status);
      }
    }
    assertEquals(1, selected.size(), "Missing or duplicate Connect runtime container");
    assertTrue(selected.getFirst().path("ready").asBoolean(false),
        "Connect worker container must be Ready");
  }

  static void requireSeparatedConnectWorkers(JsonNode market, JsonNode critical) {
    final var identities = new HashSet<String>();
    for (var worker : List.of(market, critical)) {
      for (String field : CONNECT_IDENTITY) {
        final var value = worker.path(field);
        assertTrue(value.isTextual() && !value.asText().isBlank(),
            "Missing Connect group identity: " + field);
        if (field.endsWith("REPLICATION_FACTOR")) {
          assertEquals("3", value.asText(), "Connect internal topic must retain RF3");
        } else {
          assertTrue(identities.add(value.asText()),
              "Critical and Market Data Connect must not share group or internal topics");
        }
      }
    }
  }
}
