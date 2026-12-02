package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.List;
import java.util.Map;

/** Local memory inventories for diagnostic evidence and runtime safety, without a global cap. */
final class LocalMemoryBudget {
  private LocalMemoryBudget() {}

  /** Conservative maximum for all declared controller/verification workload phases. */
  static Plan plan(List<JsonNode> manifests, List<JsonNode> helpers) {
    return LocalMemoryPlan.calculate(manifests, helpers);
  }

  /** All run-owned containers and per-node allocatable, with immutable Pod ownership. */
  static Live live(JsonNode namespacePods, JsonNode jobs, JsonNode nodes, JsonNode allPods,
      String namespace, String runId) {
    return LocalMemoryLive.calculate(namespacePods, jobs, nodes, allPods, namespace, runId);
  }

  static long bytes(String quantity) {
    return LocalMemoryQuantities.bytes(quantity);
  }

  static JsonNode items(JsonNode response, String kind) {
    final var values = response.path("items");
    if (!values.isArray()) {
      throw new IllegalStateException("Missing Kubernetes inventory: " + kind);
    }
    return values;
  }

  static String required(JsonNode value, String name) {
    if (!value.isTextual() || value.asText().isBlank()) {
      throw new IllegalStateException("Missing or malformed " + name);
    }
    return value.asText();
  }

  record Footprint(long requestBytes, long limitBytes) {}

  record Plan(long steadyBytes, long surgeBytes, long stagedBytes, long plannedMaximumBytes,
      Map<String, Long> workloads) {}

  record PodMemory(String name, String uid, String node, String phase, long requestedBytes,
      long limitBytes) {}

  record NodeMemory(String name, long allocatableBytes, long observedRequestsBytes) {}

  record Live(long liveLimitBytes, List<PodMemory> pods, List<NodeMemory> nodes) {}

  /** A fully observed resource failure, distinct from absent or ambiguous measurements. */
  static final class ActualFailure extends IllegalStateException {
    ActualFailure(String message) {
      super(message);
    }
  }
}
