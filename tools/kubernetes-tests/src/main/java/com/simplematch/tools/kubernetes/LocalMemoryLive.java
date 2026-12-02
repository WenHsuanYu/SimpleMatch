package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Reconciles live identities, health and diagnostic memory declarations without a global cap. */
final class LocalMemoryLive {
  private LocalMemoryLive() {}

  static LocalMemoryBudget.Live calculate(JsonNode namespacePods, JsonNode jobs,
      JsonNode nodes, JsonNode allPods, String namespace, String runId) {
    final var completed = LocalMemoryPodLifecycle.completedJobUids(jobs, runId);
    final var active = activePods(namespacePods, completed, namespace, runId);
    final var nodeRequests = nodeRequests(allPods);
    final var nodeMemory = nodeMemory(nodes, nodeRequests, active);
    long total = 0;
    for (var pod : active) {
      total = Math.addExact(total, pod.limitBytes());
    }
    return new LocalMemoryBudget.Live(total, active, nodeMemory);
  }

  private static List<LocalMemoryBudget.PodMemory> activePods(JsonNode namespacePods,
      Set<String> completed, String namespace, String runId) {
    final var seen = new HashSet<String>();
    final var active = new ArrayList<LocalMemoryBudget.PodMemory>();
    for (var pod : LocalMemoryBudget.items(namespacePods, "namespace Pods")) {
      requireOwnership(pod, namespace, runId, seen);
      final var memory = memory(pod, completed);
      if (memory != null) {
        active.add(memory);
      }
    }
    return List.copyOf(active);
  }

  private static void requireOwnership(JsonNode pod, String namespace, String runId,
      Set<String> seen) {
    final var metadata = pod.path("metadata");
    final String uid = LocalMemoryBudget.required(metadata.path("uid"), "Pod UID");
    final String name = LocalMemoryBudget.required(metadata.path("name"), "Pod name");
    if (!namespace.equals(metadata.path("namespace").asText())
        || !runId.equals(metadata.path("labels").path(OwnedNamespace.OWNER_LABEL).asText())
        || !seen.add(uid)) {
      throw new IllegalStateException("Pod ownership or UID ambiguous: " + name);
    }
  }

  private static LocalMemoryBudget.PodMemory memory(JsonNode pod, Set<String> completed) {
    final String name = pod.at("/metadata/name").asText();
    final String phase = LocalMemoryBudget.required(pod.at("/status/phase"), "Pod phase");
    if ("Succeeded".equals(phase)) {
      LocalMemoryPodLifecycle.requireCompleted(pod, completed);
      return null;
    }
    LocalMemoryPodLifecycle.requireHealthy(pod, phase);
    final String uid = pod.at("/metadata/uid").asText();
    final String node = LocalMemoryBudget.required(pod.at("/spec/nodeName"), "scheduled Pod node");
    final var resources = LocalMemoryFootprint.of(pod.path("spec"), true);
    return new LocalMemoryBudget.PodMemory(name, uid, node, phase,
        resources.requestBytes(), resources.limitBytes());
  }

  private static Map<String, Long> nodeRequests(JsonNode allPods) {
    final var requests = new HashMap<String, Long>();
    for (var pod : LocalMemoryBudget.items(allPods, "all cluster Pods")) {
      final String phase = pod.at("/status/phase").asText();
      if ("Succeeded".equals(phase) || "Failed".equals(phase)) {
        continue;
      }
      final String node = pod.at("/spec/nodeName").asText();
      if (!node.isBlank()) {
        final long bytes = LocalMemoryFootprint.of(pod.path("spec"), false).requestBytes();
        requests.merge(node, bytes, Math::addExact);
      }
    }
    return Map.copyOf(requests);
  }

  private static List<LocalMemoryBudget.NodeMemory> nodeMemory(JsonNode nodes,
      Map<String, Long> requests, List<LocalMemoryBudget.PodMemory> active) {
    final var records = new ArrayList<LocalMemoryBudget.NodeMemory>();
    final var observed = new HashSet<String>();
    for (var node : LocalMemoryBudget.items(nodes, "nodes")) {
      final String name = LocalMemoryBudget.required(node.at("/metadata/name"), "node name");
      if (!observed.add(name)) {
        throw new IllegalStateException("Duplicate Kubernetes node: " + name);
      }
      LocalMemoryPodLifecycle.requireNodeHealthy(node, name);
      final long capacity = LocalMemoryBudget.bytes(LocalMemoryBudget.required(
          node.at("/status/allocatable/memory"), "node allocatable memory"));
      final long demand = requests.getOrDefault(name, 0L);
      if (demand > capacity) {
        throw new LocalMemoryBudget.ActualFailure(
            "Node memory requests exceed allocatable: " + name
                + " request=" + demand + " allocatable=" + capacity);
      }
      records.add(new LocalMemoryBudget.NodeMemory(name, capacity, demand));
    }
    if (active.stream().anyMatch(pod -> !observed.contains(pod.node()))) {
      throw new IllegalStateException("Run-owned Pod scheduled on an unknown node");
    }
    return List.copyOf(records);
  }
}
