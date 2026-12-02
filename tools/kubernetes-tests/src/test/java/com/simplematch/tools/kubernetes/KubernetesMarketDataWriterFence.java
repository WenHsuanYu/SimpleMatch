package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/** Checks run-owned CRI, containerd and PID incarnation termination after writer scale-down. */
final class KubernetesMarketDataWriterFence {
  private static final String PROJECTION = "market-data-projection";
  private static final Duration COMMAND = Duration.ofSeconds(30);
  private final KubernetesScenarioTarget target;
  private final KubernetesOwnership ownership;
  private final BoundedCommand docker;
  private final KubernetesMarketDataRecoveryOwnership owner;
  private final KubernetesPostgres postgres;
  private final ObjectMapper json = new ObjectMapper();

  KubernetesMarketDataWriterFence(
      KubernetesScenarioTarget target,
      KubernetesOwnership ownership,
      BoundedCommand docker,
      KubernetesMarketDataRecoveryOwnership owner,
      KubernetesPostgres postgres) {
    this.target = target;
    this.ownership = ownership;
    this.docker = docker;
    this.owner = owner;
    this.postgres = postgres;
  }

  boolean fenced(String projectionUid, List<Task> oldTasks) throws Exception {
    final var projection = owner.deployment(PROJECTION);
    assertEquals(projectionUid, projection.path("metadata").path("uid").asText());
    if (projection.path("spec").path("replicas").asInt(-1) != 0
        || projection.path("status").path("replicas").asInt() != 0
        || projection.path("status").path("readyReplicas").asInt() != 0
        || projection.path("status").path("observedGeneration").asLong(-1)
            < projection.path("metadata").path("generation").asLong(Long.MAX_VALUE)
        || !owner.pods(PROJECTION).isEmpty()) {
      return false;
    }
    return noOldWriters(oldTasks);
  }

  void requireFenced(String projectionUid, List<Task> oldTasks) throws Exception {
    owner.requireNamespace();
    assertTrue(
        fenced(projectionUid, oldTasks), "All projection writers must remain physically fenced");
    // The physical process fence precedes exclusion of lingering conflicting database transactions.
    postgres.execute(
        "BEGIN; LOCK TABLE market_data_projection.market_data_events_outbox IN SHARE MODE NOWAIT;"
            + " ROLLBACK;",
        Map.of());
  }

  Task captureTask(JsonNode pod) throws Exception {
    final String uid = pod.path("metadata").path("uid").asText();
    final String node = pod.path("spec").path("nodeName").asText();
    final var containers = new ArrayList<JsonNode>();
    for (var container : pod.path("status").path("containerStatuses")) {
      if (PROJECTION.equals(container.path("name").asText())) {
        containers.add(container);
      }
    }
    assertEquals(1, containers.size());
    final String runtime = containers.getFirst().path("containerID").asText();
    assertTrue(runtime.startsWith("containerd://") && !node.isBlank());
    final String id = runtime.substring("containerd://".length());
    final String nodeId = requireNode(node);
    final var inspection = json.readTree(nodeCommand(nodeId, "crictl", "inspect", id).checked());
    assertEquals("CONTAINER_RUNNING", inspection.at("/status/state").asText());
    assertEquals(uid, inspection.at("/status/labels/io.kubernetes.pod.uid").asText());
    assertEquals(
        target.namespace(), inspection.at("/status/labels/io.kubernetes.pod.namespace").asText());
    assertEquals(PROJECTION, inspection.at("/status/metadata/name").asText());
    final long pid = inspection.at("/info/pid").asLong(-1);
    assertTrue(pid > 0);
    final String start =
        KubernetesQueryPolicyReplacement.startTime(
            nodeCommand(nodeId, "cat", "/proc/" + pid + "/stat").checked());
    return new Task(nodeId, uid, id, pid, start);
  }

  boolean noOldWriters(List<Task> oldTasks) throws Exception {
    final var nodes = target.client().read("get", "nodes", "-o", "json").required("items");
    assertEquals(ownership.cluster().nodeIds().size(), nodes.size());
    final var oldIds = new HashSet<String>();
    oldTasks.forEach(task -> oldIds.add(task.containerId()));
    final var observedNodeIds = new HashSet<String>();
    for (var node : nodes) {
      final String name = node.path("metadata").path("name").asText();
      final String nodeId = requireNode(name);
      assertTrue(observedNodeIds.add(nodeId), "Duplicate physical node in all-writer fence");
      final var running =
          json.readTree(nodeCommand(nodeId, "crictl", "ps", "-o", "json").checked())
              .required("containers");
      assertTrue(running.isArray());
      for (var task : running) {
        if (blocksFence(task, oldIds, target.namespace())) {
          return false;
        }
      }
    }
    assertEquals(new HashSet<>(ownership.cluster().nodeIds()), observedNodeIds);
    for (var task : oldTasks) {
      if (!incarnationAbsent(task)) {
        return false;
      }
    }
    return true;
  }

  private boolean incarnationAbsent(Task task) throws Exception {
    final String nodeId = requireNode(task.node());
    final String remaining =
        nodeCommand(nodeId, "ctr", "-n", "k8s.io", "tasks", "ls", "-q").checked();
    if (remaining.lines().anyMatch(task.containerId()::equals)) {
      return false;
    }
    final var inspection = nodeCommand(nodeId, "crictl", "inspect", task.containerId());
    if (inspection.exitCode() == 0) {
      if ("CONTAINER_RUNNING"
          .equals(json.readTree(inspection.checked()).at("/status/state").asText())) {
        return false;
      }
    } else if (!inspection.error().toLowerCase(Locale.ROOT).contains("not found")
        && !inspection.error().toLowerCase(Locale.ROOT).contains("notfound")) {
      inspection.checked();
    }
    final var process = nodeCommand(nodeId, "cat", "/proc/" + task.pid() + "/stat");
    if (process.exitCode() == 0) {
      return !task.startTime()
          .equals(KubernetesQueryPolicyReplacement.startTime(process.checked()));
    }
    if (!process.error().contains("No such file or directory")) {
      process.checked();
    }
    return true;
  }

  /** An old process or an unattributed same-namespace projection process blocks retirement. */
  static boolean blocksFence(JsonNode task, Set<String> oldIds, String namespace) {
    final String taskNamespace = task.at("/labels/io.kubernetes.pod.namespace").asText();
    return oldIds.contains(task.path("id").asText())
        || (PROJECTION.equals(task.at("/metadata/name").asText())
            && (taskNamespace.isBlank() || namespace.equals(taskNamespace)));
  }

  private String requireNode(String node) throws Exception {
    final var value =
        json.readTree(
            docker
                .run(ownership.docker().context().command("inspect", node), "", COMMAND)
                .checked());
    return verifiedNodeId(value, new HashSet<>(ownership.cluster().nodeIds()));
  }

  static String verifiedNodeId(JsonNode inspected, Collection<String> runNodeIds) {
    assertTrue(inspected.isArray() && inspected.size() == 1);
    final String id = inspected.get(0).path("Id").asText();
    assertTrue(runNodeIds.contains(id) && inspected.get(0).at("/State/Running").asBoolean());
    return id;
  }

  private BoundedCommand.Result nodeCommand(String node, String... command) throws Exception {
    final String[] args = nodeExecArguments(node, ownership.cluster().nodeIds(), command);
    return docker.run(ownership.docker().context().command(args), "", COMMAND);
  }

  static String[] nodeExecArguments(
      String verifiedNodeId, Collection<String> runNodeIds, String... command) {
    assertTrue(
        runNodeIds.contains(verifiedNodeId),
        "Node command requires a verified immutable run-owned Docker ID");
    final var args = new ArrayList<>(List.of("exec", verifiedNodeId));
    args.addAll(List.of(command));
    return args.toArray(String[]::new);
  }

  record Task(String node, String podUid, String containerId, long pid, String startTime) {}
}
