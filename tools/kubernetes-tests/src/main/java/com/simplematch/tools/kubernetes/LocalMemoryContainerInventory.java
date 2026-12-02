package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.HashSet;
import java.util.Set;

/** Matches runtime container statuses to exact Pod declarations. */
final class LocalMemoryContainerInventory {
  private static final Set<String> JAVA_WORKLOADS = Set.of("account-service", "risk-service",
      "kafka", "kafka-connect", "market-data-projection", "unified-market-data",
      "persistence", "quickfix-gateway", "query-service",
      "query-paused-account-events-v2", "query-paused-account-events-v3",
      "risk-matching-e2e-verifier");

  private LocalMemoryContainerInventory() {}

  /** Recognized Java helpers require the same diagnostics as long-lived JVM workloads. */
  static boolean requiresJvmEvidence(String workload) {
    return JAVA_WORKLOADS.contains(workload) || (workload.endsWith("-flyway")
        && JAVA_WORKLOADS.contains(workload.substring(0, workload.length() - "-flyway".length())));
  }

  static boolean complete(JsonNode statuses, JsonNode declared) {
    return statuses.isArray() && declared.isArray() && !statuses.isEmpty()
        && statuses.size() == declared.size();
  }

  static Set<String> declaredNames(JsonNode declared) {
    final var names = new HashSet<String>();
    for (var container : declared) {
      names.add(container.path("name").asText());
    }
    return names;
  }

  static boolean validLiveContainer(JsonNode status, Set<String> names) {
    return names.remove(status.path("name").asText())
        && status.path("containerID").asText().matches("containerd://[0-9a-f]{64}")
        && status.path("state").has("running");
  }
}
