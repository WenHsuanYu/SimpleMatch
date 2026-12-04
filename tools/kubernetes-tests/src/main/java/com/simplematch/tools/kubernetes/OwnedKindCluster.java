package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/** Deletes only the exact observed node IDs of this invocation's disposable cluster. */
final class OwnedKindCluster {
  private final BoundedCommand commands;
  private final DockerIdentity docker;
  private final DockerContext context;
  private final KubernetesOwnership.Cluster cluster;
  private final Path kubeconfig;

  OwnedKindCluster(
      BoundedCommand commands,
      DockerIdentity docker,
      KubernetesOwnership.Cluster cluster,
      Path kubeconfig,
      String runId) {
    if (!cluster.created()
        || !cluster.prepared()
        || cluster.uid().isBlank()
        || !cluster.name().equals(KindMode.namespace(runId))
        || !kubeconfig.isAbsolute()
        || !kubeconfig.endsWith("kubeconfig")) {
      throw new IllegalArgumentException("cluster cleanup requires explicit run-created ownership");
    }
    this.commands = commands;
    this.docker = java.util.Objects.requireNonNull(docker);
    this.context = docker.context();
    this.cluster = cluster;
    this.kubeconfig = kubeconfig;
  }

  static List<JsonNode> inspect(BoundedCommand commands, DockerContext context, String cluster)
      throws Exception {
    final String ids =
        commands
            .run(
                context.command(
                    "ps",
                    "-aq",
                    "--no-trunc",
                    "--filter",
                    "label=io.x-k8s.kind.cluster=" + cluster),
                "",
                Duration.ofSeconds(30))
            .checked();
    final var result = new ArrayList<JsonNode>();
    for (String id : ids.lines().toList()) {
      result.add(
          new ObjectMapper()
              .readTree(
                  commands
                      .run(context.command("inspect", id), "", Duration.ofSeconds(30))
                      .checked())
              .get(0));
    }
    return List.copyOf(result);
  }

  /** Rejects foreign same-label Docker containers before their IDs can become cleanup authority. */
  static void requireCanonicalNodes(List<JsonNode> nodes, String cluster) {
    final var expected =
        new HashMap<>(
            Map.of(
                cluster + "-control-plane", "control-plane",
                cluster + "-worker", "worker",
                cluster + "-worker2", "worker",
                cluster + "-worker3", "worker"));
    if (nodes.size() != expected.size()) {
      throw new IllegalStateException("Disposable kind node inventory is incomplete or ambiguous");
    }
    final var identities = new HashSet<String>();
    for (var node : nodes) {
      final String name = node.path("Name").asText().replaceFirst("^/", "");
      final String id = node.path("Id").asText();
      final var labels = node.path("Config").path("Labels");
      final String role = expected.remove(name);
      if (role == null
          || !role.equals(labels.path("io.x-k8s.kind.role").asText())
          || !cluster.equals(labels.path("io.x-k8s.kind.cluster").asText())
          || !id.matches("[0-9a-f]{64}")
          || !identities.add(id)) {
        throw new IllegalStateException("Disposable kind nodes contain an unowned identity");
      }
    }
    if (!expected.isEmpty()) {
      throw new IllegalStateException("Disposable kind node names do not match the created run");
    }
  }

  /** Captures Docker's native event history, not a synthetic ownership receipt. */
  static void requireCreatedByDocker(
      BoundedCommand commands,
      DockerContext context,
      List<JsonNode> nodes,
      String cluster,
      Instant from,
      Instant until,
      String anchorName)
      throws Exception {
    final String output =
        commands
            .run(
                context.command(
                    "events",
                    "--since",
                    from.toString(),
                    "--until",
                    until.toString(),
                    "--format",
                    "{{json .}}"),
                "",
                Duration.ofSeconds(35))
            .checked();
    final var mapper = new ObjectMapper();
    final var events = new ArrayList<JsonNode>();
    for (String line : output.lines().toList()) {
      if (!line.isBlank()) {
        events.add(mapper.readTree(line));
      }
    }
    requireCreationEvents(events, nodes, cluster, from, until, anchorName);
  }

  /** Rejects replaced nodes, incomplete Docker event history and unowned create events. */
  static void requireCreationEvents(
      List<JsonNode> events,
      List<JsonNode> nodes,
      String cluster,
      Instant from,
      Instant until,
      String anchorName) {
    requireCanonicalNodes(nodes, cluster);
    // Presence of a preceding sentinel in Docker's FIFO buffer proves later events were retained.
    // Counting time-filtered events alone does not prove this.
    if (!from.isBefore(until) || events.size() >= 256 || anchorName.isBlank()) {
      throw new IllegalStateException("Docker creation history cannot prove run ownership");
    }
    final Map<String, String> original = new HashMap<>();
    for (var node : nodes) {
      original.put(node.path("Name").asText().replaceFirst("^/", ""), node.path("Id").asText());
    }
    final var created = new HashSet<String>();
    boolean anchored = false;
    long anchorTime = Long.MIN_VALUE;
    for (var event : events) {
      final var actor = event.path("Actor");
      final var attributes = actor.path("Attributes");
      final String id = actor.path("ID").asText();
      final long timestamp = event.path("timeNano").asLong(Long.MIN_VALUE);
      if (anchorName.equals(id)) {
        if (anchored
            || !"volume".equals(event.path("Type").asText())
            || !"create".equals(event.path("Action").asText())
            || !"local".equals(attributes.path("driver").asText())
            || !event.path("timeNano").isIntegralNumber()) {
          throw new IllegalStateException("Docker event anchor is not a unique volume creation");
        }
        anchored = true;
        anchorTime = timestamp;
      }
      if (!cluster.equals(attributes.path("io.x-k8s.kind.cluster").asText())) {
        continue;
      }
      final String name = attributes.path("name").asText();
      final String action = event.path("Action").asText();
      if (!anchored
          || !"container".equals(event.path("Type").asText())
          || !event.path("timeNano").isIntegralNumber()
          || timestamp < anchorTime
          || timestamp > until.getEpochSecond() * 1_000_000_000L + until.getNano()) {
        throw new IllegalStateException("Kind Docker event has an invalid origin or timestamp");
      }
      if ("destroy".equals(action) || "rename".equals(action)) {
        throw new IllegalStateException("Kind node was removed or renamed during creation");
      }
      if ("create".equals(action) && (!id.equals(original.get(name)) || !created.add(id))) {
        throw new IllegalStateException("Docker create event differs from the kind node identity");
      }
    }
    if (!anchored
        || anchorTime < from.getEpochSecond() * 1_000_000_000L + from.getNano()
        || anchorTime > until.getEpochSecond() * 1_000_000_000L + until.getNano()
        || !created.equals(Set.copyOf(original.values()))) {
      throw new IllegalStateException("No complete Docker create history for this kind run");
    }
  }

  /** Keeps provenance-verified node IDs authoritative across subsequent Docker inspections. */
  static void requireSameNodes(List<JsonNode> originals, List<JsonNode> current, String cluster) {
    requireCanonicalNodes(originals, cluster);
    requireCanonicalNodes(current, cluster);
    final Set<String> expected =
        originals.stream()
            .map(node -> node.path("Id").asText())
            .collect(java.util.stream.Collectors.toSet());
    final Set<String> observed =
        current.stream()
            .map(node -> node.path("Id").asText())
            .collect(java.util.stream.Collectors.toSet());
    if (!expected.equals(observed)) {
      throw new IllegalStateException("Kind node identities changed after creation evidence");
    }
  }

  static List<String> volumes(List<JsonNode> nodes) {
    final var names = new TreeSet<String>();
    for (var node : nodes) {
      for (var mount : node.path("Mounts")) {
        if ("volume".equals(mount.path("Type").asText())) {
          names.add(mount.path("Name").asText());
        }
      }
    }
    return List.copyOf(names);
  }

  static void requireNoAbandoned(BoundedCommand commands, DockerContext context) throws Exception {
    final String ids =
        commands
            .run(
                context.command(
                    "ps", "-aq", "--no-trunc", "--filter", "label=io.x-k8s.kind.cluster"),
                "",
                Duration.ofSeconds(30))
            .checked();
    for (String id : ids.lines().toList()) {
      final var node =
          new ObjectMapper()
              .readTree(
                  commands
                      .run(context.command("inspect", id), "", Duration.ofSeconds(20))
                      .checked())
              .get(0);
      final String name = node.path("Config").path("Labels").path("io.x-k8s.kind.cluster").asText();
      if (name.startsWith("simplematch-s3-")) {
        throw new IllegalStateException(
            "An existing disposable run requires explicit cleanup: "
                + name
                + ", node "
                + id
                + ". Inspect with Docker/kind before manual cleanup");
      }
    }
  }

  boolean isGone() throws Exception {
    docker.requireCurrent(commands);
    if (!inspect(commands, context, cluster.name()).isEmpty()) {
      return false;
    }
    requireVolumesGone(cluster.volumes());
    return true;
  }

  void delete() throws Exception {
    docker.requireCurrent(commands);
    final var current = inspect(commands, context, cluster.name());
    if (current.isEmpty()) {
      requireVolumesGone(cluster.volumes());
      return;
    }
    requireOwnedNodes(current);
    requireApiIdentityIfReachable();
    final var expectedVolumes = new HashSet<>(cluster.volumes());
    expectedVolumes.addAll(volumes(current));
    for (var node : current) {
      docker.requireCurrent(commands);
      commands
          .run(
              context.command("rm", "--force", "--volumes", node.path("Id").asText()),
              "",
              Duration.ofSeconds(45))
          .checked();
    }
    docker.requireCurrent(commands);
    if (!inspect(commands, context, cluster.name()).isEmpty()) {
      throw new IllegalStateException("owned kind nodes survived cleanup");
    }
    requireVolumesGone(List.copyOf(expectedVolumes));
  }

  private void requireOwnedNodes(List<JsonNode> current) {
    final Set<String> expected = Set.copyOf(cluster.nodeIds());
    if (expected.size() != 4) {
      throw new IllegalStateException("Cleanup requires four original Docker node identities");
    }
    for (var node : current) {
      if (!matchesOriginalNode(node, cluster.name(), expected)) {
        throw new IllegalStateException(
            "A kind node has an unexpected cluster label or container ID. "
                + "Cluster deletion is blocked.");
      }
    }
  }

  static boolean matchesOriginalNode(JsonNode node, String clusterName, Set<String> expectedIds) {
    return expectedIds.contains(node.path("Id").asText())
        && clusterName.equals(
            node.path("Config").path("Labels").path("io.x-k8s.kind.cluster").asText());
  }

  private void requireApiIdentityIfReachable() throws Exception {
    if (cluster.uid().isEmpty() || !Files.isRegularFile(kubeconfig)) {
      return;
    }
    final var result =
        commands.run(
            List.of(
                "kubectl",
                "--kubeconfig",
                kubeconfig.toString(),
                "--context",
                "kind-" + cluster.name(),
                "--request-timeout=10s",
                "get",
                "namespace",
                "kube-system",
                "-o",
                "json"),
            "",
            Duration.ofSeconds(15));
    if (result.exitCode() == 0
        && !cluster
            .uid()
            .equals(
                new ObjectMapper()
                    .readTree(result.checked())
                    .path("metadata")
                    .path("uid")
                    .asText())) {
      throw new IllegalStateException(
          "The reachable Kubernetes cluster UID differs from the recorded UID. "
              + "Node deletion is blocked.");
    }
  }

  private void requireVolumesGone(List<String> names) throws Exception {
    for (String name : names) {
      docker.requireCurrent(commands);
      final var result =
          commands.run(context.command("volume", "inspect", name), "", Duration.ofSeconds(15));
      if (result.exitCode() == 0) {
        throw new IllegalStateException("recorded kind volume survived node cleanup: " + name);
      }
      if (!result.error().toLowerCase(Locale.ROOT).contains("no such volume")) {
        result.checked();
      }
    }
  }
}
