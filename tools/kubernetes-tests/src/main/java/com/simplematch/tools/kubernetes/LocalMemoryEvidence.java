package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Enforces kernel-backed Local memory limits at each required deployment phase. */
final class LocalMemoryEvidence {
  private final KubernetesScenarioTarget target;
  private final KubernetesOwnership ownership;
  private final BoundedCommand docker;

  LocalMemoryEvidence(KubernetesSettings settings, KubernetesScenarioTarget target)
      throws Exception {
    this.target = target;
    ownership = target.ownership();
    if (settings.mode() != KindMode.DISPOSABLE
        || ownership.mode() != KindMode.DISPOSABLE
        || !ownership.cluster().created()
        || !ownership.cluster().prepared()
        || !ownership.runId().equals(target.run().runId())
        || !ownership.namespace().equals(target.namespace())
        || !ownership.cluster().name().equals(KindMode.DISPOSABLE.cluster(ownership.runId()))) {
      throw new IllegalStateException("Local memory sampling requires its original disposable run");
    }
    docker = ownership.docker().context().commands(settings.root());
  }

  /**
   * Fails the owning JUnit task if a required phase has incomplete or unsafe memory observations.
   */
  void sample(String phase) throws Exception {
    try {
      observe(phase);
    } catch (Exception failure) {
      throw new IllegalStateException("Local memory check failed at phase " + phase, failure);
    }
  }

  private void observe(String phase) throws Exception {
    requirePhase(phase);
    ownership.docker().requireCurrent(docker);
    requireNamespace();
    final var pods = target.client().read("get", "pods", "-o", "json");
    final var jobs = target.client().read("get", "jobs", "-o", "json");
    final var nodes = target.client().read("get", "nodes", "-o", "json");
    recordHealth(target.run().evidence(), phase, pods, nodes);
    final var allPods = target.client().read("get", "pods", "--all-namespaces", "-o", "json");
    final var live =
        LocalMemoryBudget.live(
            pods, jobs, nodes, allPods, target.namespace(), target.run().runId());
    if (live.pods().isEmpty()) {
      throw new IllegalStateException("No active run-owned Pod memory to certify");
    }
    final var observed = new LocalMemoryContainers(ownership, docker).measure(pods, live);
    ownership.docker().requireCurrent(docker);
    requireNamespace();
    final var after = target.client().read("get", "pods", "-o", "json");
    final var afterNodes = target.client().read("get", "nodes", "-o", "json");
    recordHealth(target.run().evidence(), phase + "-after", after, afterNodes);
    LocalMemoryIncarnations.requireSame(pods, after);
    if (!nodeIdentities(nodes).equals(nodeIdentities(afterNodes))) {
      throw new IllegalStateException("Node identity changed during Local memory sample");
    }
    LocalMemoryBudget.live(after, target.client().read("get", "jobs", "-o", "json"),
        afterNodes, target.client().read("get", "pods", "--all-namespaces", "-o", "json"),
        target.namespace(), target.run().runId());
    record(target.run().evidence(), phase, nodes, live, observed);
  }

  private static void recordHealth(Path evidence, String phase, JsonNode pods, JsonNode nodes)
      throws IOException {
    final var json = new ObjectMapper();
    final var podStatus = json.createArrayNode();
    for (var pod : LocalMemoryBudget.items(pods, "pods")) {
      final var status = json.createObjectNode()
          .put("name", pod.at("/metadata/name").asText())
          .put("uid", pod.at("/metadata/uid").asText())
          .put("node", pod.at("/spec/nodeName").asText());
      status.set("status", DiagnosticText.redact(pod.path("status")));
      podStatus.add(status);
    }
    final var nodeStatus = json.createArrayNode();
    for (var node : LocalMemoryBudget.items(nodes, "nodes")) {
      final var status = json.createObjectNode()
          .put("name", node.at("/metadata/name").asText())
          .put("uid", node.at("/metadata/uid").asText());
      status.set("status", DiagnosticText.redact(node.path("status")));
      nodeStatus.add(status);
    }
    Files.write(evidence.resolve("health-" + phase + ".json"),
        json.writeValueAsBytes(Map.of("phase", phase, "pods", podStatus, "nodes", nodeStatus)),
        StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
  }

  static void record(Path evidence, String phase, JsonNode nodes, LocalMemoryBudget.Live live,
      List<ContainerMemory> containers) throws IOException {
    requirePhase(phase);
    final var nodeUids = nodeIdentities(nodes);
    for (var sample : containers) {
      if (!nodeUids.containsKey(sample.node())) {
        throw new IllegalStateException("Memory sample lacks an observed node UID");
      }
    }
    final var receipt = Map.of("phase", phase, "inventory", live, "nodeUids", nodeUids,
        "containers", containers);
    // Record the raw kernel/CRI measurements even if their classification fails closed.
    Files.write(evidence.resolve("memory-" + phase + ".json"),
        new ObjectMapper().writeValueAsBytes(receipt),
        StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
    classify(containers);
  }

  private static void requirePhase(String phase) {
    if (!phase.matches("[a-z0-9][a-z0-9-]{0,63}")) {
      throw new IllegalArgumentException("Invalid memory observation phase");
    }
  }

  private static Map<String, String> nodeIdentities(JsonNode nodes) {
    final Map<String, String> nodeUids = new HashMap<>();
    for (var node : LocalMemoryBudget.items(nodes, "nodes")) {
      final String name = LocalMemoryBudget.required(node.at("/metadata/name"), "node name");
      final String uid = LocalMemoryBudget.required(node.at("/metadata/uid"), "node UID");
      if (nodeUids.putIfAbsent(name, uid) != null) {
        throw new IllegalStateException("Duplicate node identity in memory observation");
      }
    }
    return Map.copyOf(nodeUids);
  }

  /** JVM tooling is optional; missing kernel/process evidence always fails closed. */
  static String classify(List<ContainerMemory> containers) {
    if (containers.isEmpty()) {
      throw new IllegalStateException("No container memory observations were recorded");
    }
    for (var container : containers) {
      requireCoreEvidence(container);
      if (!"MEASURED".equals(container.status())) {
        throw new IllegalStateException("Local container memory evidence UNVERIFIED");
      }
    }
    return "MEASURED";
  }

  private static void requireCoreEvidence(ContainerMemory container) {
    if (container.cgroup() == null || container.process() == null) {
      throw new IllegalStateException("Local container memory evidence UNVERIFIED");
    }
  }

  private void requireNamespace() throws Exception {
    final var metadata =
        target.client().read("get", "namespace", target.namespace(), "-o", "json").path("metadata");
    if (!ownership.namespaceUid().equals(metadata.path("uid").asText())
        || !ownership
            .runId()
            .equals(metadata.path("labels").path(OwnedNamespace.OWNER_LABEL).asText())) {
      throw new IllegalStateException("Memory sample namespace ownership changed");
    }
  }

  static String cgroupPath(String observed) {
    return LocalMemoryLinuxMetrics.cgroupPath(observed);
  }

  static CgroupMemory parseCgroup(String current, String peak, String limit, String events) {
    return LocalMemoryLinuxMetrics.parseCgroup(current, peak, limit, events);
  }

  record CgroupMemory(
      long currentBytes, long peakBytes, long limitBytes, long highEventCount, long oomKillCount) {}

  record ProcessMemory(long rssBytes, long rssHighWaterBytes) {}

  record ContainerMemory(
      String pod,
      String podUid,
      String node,
      String container,
      String containerId,
      String status,
      String limitation,
      CgroupMemory cgroup,
      ProcessMemory process,
      String jvmStatus,
      String jvmHeapInfo,
      String jvmNativeMemory) {}
}
