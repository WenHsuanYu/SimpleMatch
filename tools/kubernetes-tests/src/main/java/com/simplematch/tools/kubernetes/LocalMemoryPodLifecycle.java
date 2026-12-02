package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.HashSet;
import java.util.Set;

/** Decides when an owned Pod can be excluded and detects historical OOM/pressure. */
final class LocalMemoryPodLifecycle {
  private LocalMemoryPodLifecycle() {}

  static Set<String> completedJobUids(JsonNode jobs, String runId) {
    final var completed = new HashSet<String>();
    for (var job : LocalMemoryBudget.items(jobs, "Jobs")) {
      if (!runId.equals(job.at("/metadata/labels/simplematch.io~1verification-run").asText())) {
        throw new IllegalStateException("Unowned Job in run namespace");
      }
      for (var condition : job.path("status").path("conditions")) {
        if ("Complete".equals(condition.path("type").asText())
            && "True".equals(condition.path("status").asText())) {
          completed.add(LocalMemoryBudget.required(job.at("/metadata/uid"),
              "completed Job UID"));
        }
      }
    }
    return Set.copyOf(completed);
  }

  static void requireCompleted(JsonNode pod, Set<String> jobs) {
    if (!completedJob(pod, jobs) && !completedImageProbe(pod)) {
      throw new IllegalStateException("Only a verified completed Job or image probe can be "
          + "staged: " + pod.at("/metadata/name").asText());
    }
  }

  static void requireHealthy(JsonNode pod, String phase) {
    final String name = pod.at("/metadata/name").asText();
    if ("Failed".equals(phase) || !Set.of("Running", "Pending", "Unknown").contains(phase)) {
      throw new LocalMemoryBudget.ActualFailure(
          "Unhealthy run-owned Pod: " + name + " (" + phase + ")");
    }
    requireSchedulable(pod, name);
    requireNoOomKilled(pod, name);
  }

  private static void requireSchedulable(JsonNode pod, String name) {
    for (var condition : pod.path("status").path("conditions")) {
      if ("PodScheduled".equals(condition.path("type").asText())
          && "False".equals(condition.path("status").asText())
          && "Unschedulable".equals(condition.path("reason").asText())) {
        throw new LocalMemoryBudget.ActualFailure(
            "Run-owned Pod is unschedulable: " + name + " ("
                + condition.path("message").asText() + ")");
      }
    }
  }

  private static void requireNoOomKilled(JsonNode pod, String name) {
    for (String field : java.util.List.of("containerStatuses", "initContainerStatuses")) {
      for (var status : pod.path("status").path(field)) {
        if ("OOMKilled".equals(status.at("/lastState/terminated/reason").asText())
            || "OOMKilled".equals(status.at("/state/terminated/reason").asText())) {
          throw new LocalMemoryBudget.ActualFailure("Run-owned container was OOMKilled: " + name);
        }
      }
    }
  }

  static void requireNodeHealthy(JsonNode node, String name) {
    boolean ready = false;
    boolean memoryHealthy = false;
    for (var condition : node.path("status").path("conditions")) {
      if ("Ready".equals(condition.path("type").asText())) {
        ready = "True".equals(condition.path("status").asText());
      }
      if ("MemoryPressure".equals(condition.path("type").asText())) {
        memoryHealthy = "False".equals(condition.path("status").asText());
      }
    }
    if (!ready || !memoryHealthy) {
      throw new LocalMemoryBudget.ActualFailure(
          "Kubernetes node is not ready or is under memory pressure: " + name);
    }
  }

  private static boolean completedJob(JsonNode pod, Set<String> jobs) {
    for (var owner : pod.at("/metadata/ownerReferences")) {
      if ("Job".equals(owner.path("kind").asText())
          && jobs.contains(owner.path("uid").asText())) {
        return true;
      }
    }
    return false;
  }

  private static boolean completedImageProbe(JsonNode pod) {
    final String name = pod.at("/metadata/name").asText();
    if (!name.matches("image-probe-[0-9]+")
        || !"Never".equals(pod.at("/spec/restartPolicy").asText())
        || !pod.at("/metadata/ownerReferences").isMissingNode()) {
      return false;
    }
    final var declared = pod.at("/spec/containers");
    final var statuses = pod.at("/status/containerStatuses");
    return declared.isArray() && !declared.isEmpty() && statuses.isArray()
        && declared.size() == statuses.size() && successful(statuses);
  }

  private static boolean successful(JsonNode statuses) {
    for (var status : statuses) {
      if (status.at("/state/terminated/exitCode").asInt(-1) != 0
          || "OOMKilled".equals(status.at("/lastState/terminated/reason").asText())) {
        return false;
      }
    }
    return true;
  }
}
