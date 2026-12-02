package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Reports declared workload compositions; their sum is not an acceptance threshold. */
final class LocalMemoryPlan {
  private static final Set<String> MODELED_POD_KINDS =
      Set.of("Deployment", "StatefulSet", "Job", "Pod");
  private static final Set<String> NON_POD_KINDS = Set.of("ConfigMap", "Lease",
      "NetworkPolicy", "PodDisruptionBudget", "Role", "RoleBinding", "Service",
      "ServiceAccount");

  private LocalMemoryPlan() {}

  static LocalMemoryBudget.Plan calculate(List<JsonNode> manifests, List<JsonNode> helpers) {
    long steady = 0;
    long surge = 0;
    long stagedJob = 0;
    long concurrentHelpers = 0;
    final var workloads = new HashMap<String, Long>();
    for (var source : List.of(manifests, helpers)) {
      for (var document : source) {
        final var item = item(document);
        if (item == null) {
          continue;
        }
        if (workloads.putIfAbsent(item.key(), item.total()) != null) {
          throw new IllegalStateException("Duplicate Local memory workload: " + item.key());
        }
        if ("Job".equals(item.kind())) {
          stagedJob = Math.max(stagedJob, item.total());
        } else if ("Pod".equals(item.kind())) {
          concurrentHelpers = Math.addExact(concurrentHelpers, item.total());
        } else {
          steady = Math.addExact(steady, item.total());
          surge = Math.addExact(surge, item.surgeBytes());
        }
      }
    }
    final long staged = Math.addExact(stagedJob, concurrentHelpers);
    final long maximum = Math.addExact(Math.addExact(steady, surge), staged);
    return new LocalMemoryBudget.Plan(steady, surge, staged, maximum,
        Map.copyOf(workloads));
  }

  private static Item item(JsonNode document) {
    final String kind = document.path("kind").asText();
    if (!requiresPodFootprint(kind)) {
      return null;
    }
    final String name = LocalMemoryBudget.required(
        document.path("metadata").path("name"), "workload name");
    final var template = "Pod".equals(kind) ? document.path("spec")
        : document.at("/spec/template/spec");
    final long unit = LocalMemoryFootprint.of(template, true).limitBytes();
    final int replicas = "Job".equals(kind)
        ? count(document.at("/spec/parallelism"), 1, "job parallelism")
        : "Pod".equals(kind) ? 1
        : count(document.at("/spec/replicas"), 1, "workload replicas");
    final long total = Math.multiplyExact(unit, replicas);
    final long surge = "Deployment".equals(kind)
        ? Math.multiplyExact(unit, deploymentSurge(document, replicas)) : 0;
    return new Item(kind, kind + "/" + name, total, surge);
  }

  private static boolean requiresPodFootprint(String kind) {
    if (NON_POD_KINDS.contains(kind)) {
      return false;
    }
    if ("DaemonSet".equals(kind)) {
      throw new IllegalStateException("Local DaemonSet requires an exact node-count plan");
    }
    if (!MODELED_POD_KINDS.contains(kind)) {
      throw new IllegalStateException("Unmodeled Local resource kind: " + kind);
    }
    return true;
  }

  private static long deploymentSurge(JsonNode document, int replicas) {
    if ("Recreate".equals(document.at("/spec/strategy/type").asText())) {
      return 0;
    }
    final var configured = document.at("/spec/strategy/rollingUpdate/maxSurge");
    final String surge = configured.isMissingNode() ? "25%" : configured.asText();
    if (surge.endsWith("%")) {
      try {
        final int percentage = Integer.parseInt(surge.substring(0, surge.length() - 1));
        if (percentage < 0 || percentage > 100) {
          throw new IllegalArgumentException("Invalid deployment maxSurge: " + surge);
        }
        return (Math.multiplyExact((long) replicas, percentage) + 99) / 100;
      } catch (NumberFormatException invalid) {
        throw new IllegalArgumentException("Invalid deployment maxSurge: " + surge, invalid);
      }
    }
    return count(configured, 0, "deployment maxSurge");
  }

  private static int count(JsonNode source, int fallback, String name) {
    if (source.isMissingNode()) {
      return fallback;
    }
    if (!source.isIntegralNumber() || !source.canConvertToInt() || source.intValue() < 0) {
      throw new IllegalArgumentException("Invalid " + name);
    }
    return source.intValue();
  }

  private record Item(String kind, String key, long total, long surgeBytes) {}
}
