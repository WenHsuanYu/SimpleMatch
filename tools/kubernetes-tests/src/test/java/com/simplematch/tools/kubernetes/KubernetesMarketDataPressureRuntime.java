package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeMap;

/** Samples CRI CPU counters and RSS gauges for the exact disposable run's containers. */
final class KubernetesMarketDataPressureRuntime {
  private static final String PROJECTION = "market-data-projection";
  private static final Set<String> REQUIRED =
      Set.of(
          "postgres",
          "kafka",
          "kafka-connect",
          "market-data-connect",
          "matching",
          "risk-service",
          "account-service",
          "persistence",
          "quickfix-gateway",
          "query-service",
          "marketdata-streamer",
          "redis");
  private static final Duration COMMAND = Duration.ofSeconds(30);
  private static final Comparator<Container> ORDER = Comparator.comparing(Container::id);
  private final KubernetesScenarioTarget target;
  private final KubernetesOwnership ownership;
  private final BoundedCommand docker;
  private final ObjectMapper json = new ObjectMapper();

  KubernetesMarketDataPressureRuntime(KubernetesBusinessEnvironment.PublicOrder context)
      throws Exception {
    target = context.target();
    ownership =
        KubernetesOwnership.read(
            target.run().evidence().resolve("ownership.json"), context.settings().coordination());
    require(
        ownership.mode() == KindMode.DISPOSABLE
            && ownership.cluster().created()
            && ownership.cluster().prepared()
            && ownership.runId().equals(target.run().runId())
            && ownership.namespace().equals(target.namespace())
            && ownership.cluster().name().equals(KindMode.DISPOSABLE.cluster(ownership.runId())),
        "Runtime sampling requires the original disposable run");
    docker = ownership.docker().context().commands(context.settings().root());
  }

  /** Samples both the API inventory and CRI, rejecting any identity drift within the sample. */
  Sample sample(boolean projectionFenced) throws Exception {
    final String started = Instant.now().toString();
    ownership.docker().requireCurrent(docker);
    requireNamespace();
    final var expected = inventory(projectionFenced);
    final var byNode = new TreeMap<String, List<Container>>();
    for (var owner : expected) {
      byNode.computeIfAbsent(owner.node(), ignored -> new ArrayList<>()).add(owner);
    }
    final var measured = new ArrayList<Measurement>();
    final var seenNodes = new HashSet<String>();
    for (var entry : byNode.entrySet()) {
      final String id =
          docker
              .run(
                  ownership
                      .docker()
                      .context()
                      .command("inspect", "--format", "{{.Id}}", entry.getKey()),
                  "",
                  COMMAND)
              .checked()
              .strip();
      require(
          ownership.cluster().nodeIds().contains(id) && seenNodes.add(id),
          "Runtime node is not a unique run-owned node");
      // Use the immutable Docker node ID for the actual read; never follow a reused node name.
      final var raw =
          json.readTree(
              docker
                  .run(
                      ownership
                          .docker()
                          .context()
                          .command(
                              "exec",
                              id,
                              "crictl",
                              "stats",
                              "--label",
                              "io.kubernetes.pod.namespace=" + target.namespace(),
                              "-o",
                              "json"),
                      "",
                      COMMAND)
                  .checked());
      measured.addAll(parse(raw, target.namespace(), entry.getValue()));
    }
    ownership.docker().requireCurrent(docker);
    requireNamespace();
    require(
        expected.equals(inventory(projectionFenced)),
        "Container inventory changed during runtime sample");
    measured.sort(Comparator.comparing(Measurement::container, ORDER));
    return new Sample(started, Instant.now().toString(), measured);
  }

  private void requireNamespace() throws Exception {
    final var value = target.client().read("get", "namespace", target.namespace(), "-o", "json");
    require(
        ownership.namespaceUid().equals(value.at("/metadata/uid").asText())
            && ownership
                .runId()
                .equals(
                    value
                        .path("metadata")
                        .path("labels")
                        .path(OwnedNamespace.OWNER_LABEL)
                        .asText()),
        "Runtime namespace ownership changed");
  }

  private List<Container> inventory(boolean projectionFenced) throws Exception {
    final var pods = target.client().read("get", "pods", "-o", "json").required("items");
    final var owners = new ArrayList<Container>();
    final var workloads = new HashSet<String>();
    final var ids = new HashSet<String>();
    for (var pod : pods) {
      final var metadata = pod.required("metadata");
      require(
          ownership
              .runId()
              .equals(metadata.path("labels").path(OwnedNamespace.OWNER_LABEL).asText()),
          "Unowned Pod in disposable namespace");
      final String phase = pod.at("/status/phase").asText();
      if (Set.of("Succeeded", "Failed").contains(phase)) {
        continue;
      }
      final String workload = metadata.path("labels").path("app.kubernetes.io/name").asText();
      require(
          !workload.isBlank()
              && "Running".equals(phase)
              && !metadata.hasNonNull("deletionTimestamp"),
          "Non-running or unlabelled workload in sample");
      final String name = metadata.required("name").asText();
      final String uid = metadata.required("uid").asText();
      final String node = pod.at("/spec/nodeName").asText();
      require(!name.isBlank() && !uid.isBlank() && !node.isBlank(), "Incomplete Pod identity");
      final var containers = pod.at("/status/containerStatuses");
      require(
          containers.isArray()
              && containers.size() > 0
              && containers.size() == pod.at("/spec/containers").size(),
          "Incomplete container inventory");
      final var names = new HashSet<String>();
      for (var container : containers) {
        final String runtime = container.path("containerID").asText();
        final String containerName = container.path("name").asText();
        require(
            runtime.matches("containerd://[0-9a-f]{64}")
                && container.path("state").hasNonNull("running")
                && container.path("ready").asBoolean()
                && !containerName.isBlank()
                && names.add(containerName),
            "Container is not a unique Ready runtime");
        final String id = runtime.substring("containerd://".length());
        require(ids.add(id), "Duplicate container runtime ID");
        owners.add(new Container(node, name, uid, workload, containerName, id));
      }
      workloads.add(workload);
    }
    require(workloads.containsAll(REQUIRED), "Missing required critical or shared workload");
    require(
        workloads.contains(PROJECTION) != projectionFenced,
        "Projection presence does not match the experiment phase");
    owners.sort(ORDER);
    return List.copyOf(owners);
  }

  /** Converts CRI measurements only after exact identity and coverage reconciliation. */
  static List<Measurement> parse(JsonNode response, String namespace, List<Container> expected) {
    final var owners = new HashMap<String, Container>();
    for (var owner : expected) {
      require(owners.put(owner.id(), owner) == null, "Duplicate expected container ID");
    }
    final var stats = response.path("stats");
    require(stats.isArray(), "CRI statistics array is missing");
    final var measured = new ArrayList<Measurement>();
    for (var row : stats) {
      final var attributes = row.path("attributes");
      final var owner = owners.remove(attributes.path("id").asText());
      require(owner != null, "Foreign or duplicate CRI container statistic");
      final var labels = attributes.path("labels");
      require(
          namespace.equals(labels.path("io.kubernetes.pod.namespace").asText())
              && owner.uid().equals(labels.path("io.kubernetes.pod.uid").asText())
              && owner.pod().equals(labels.path("io.kubernetes.pod.name").asText())
              && owner.name().equals(attributes.at("/metadata/name").asText()),
          "CRI container statistic identity mismatch");
      final var cpu = row.path("cpu");
      final var memory = row.path("memory");
      measured.add(
          new Measurement(
              owner,
              positiveTimestamp(cpu),
              number(field(cpu, "usageCoreNanoSeconds", "usage_core_nano_seconds").path("value")),
              positiveTimestamp(memory),
              number(field(memory, "rssBytes", "rss_bytes").path("value"))));
    }
    require(owners.isEmpty(), "Missing expected container statistic");
    measured.sort(Comparator.comparing(Measurement::container, ORDER));
    return List.copyOf(measured);
  }

  private static JsonNode field(JsonNode parent, String camel, String snake) {
    require(!(parent.has(camel) && parent.has(snake)), "Ambiguous CRI field: " + camel);
    return parent.has(camel) ? parent.path(camel) : parent.path(snake);
  }

  private static long positiveTimestamp(JsonNode parent) {
    final long value = number(parent.path("timestamp"));
    require(value > 0, "Missing CRI sample timestamp");
    return value;
  }

  private static long number(JsonNode value) {
    require(
        (value.isIntegralNumber() || value.isTextual()) && value.asText().matches("[0-9]+"),
        "Missing or malformed CRI counter");
    try {
      return Long.parseLong(value.asText());
    } catch (NumberFormatException invalid) {
      throw new IllegalStateException("CRI counter exceeds signed long range", invalid);
    }
  }

  /** Reports CPU deltas only for continuing container incarnations and RSS as endpoint gauges. */
  static Interval between(Sample before, Sample after) {
    require(
        !before.measurements().isEmpty() && !after.measurements().isEmpty(),
        "Runtime interval requires nonempty endpoint measurements");
    final var previous = new TreeMap<String, Measurement>();
    for (var value : before.measurements()) {
      require(previous.put(value.container().id(), value) == null, "Duplicate before container");
    }
    final var continuing = new ArrayList<Delta>();
    final var added = new ArrayList<Container>();
    final var seen = new HashSet<String>();
    for (var current : after.measurements()) {
      require(seen.add(current.container().id()), "Duplicate after container");
      final var old = previous.remove(current.container().id());
      if (old == null) {
        added.add(current.container());
        continue;
      }
      require(old.container().equals(current.container()), "Same ID changed container identity");
      require(
          current.cpuTimestamp() > old.cpuTimestamp()
              && current.memoryTimestamp() >= old.memoryTimestamp()
              && current.cpuNanos() >= old.cpuNanos(),
          "CRI time or CPU counter regressed");
      final long elapsed = current.cpuTimestamp() - old.cpuTimestamp();
      final long cpu = current.cpuNanos() - old.cpuNanos();
      continuing.add(
          new Delta(
              current.container(),
              elapsed,
              cpu,
              (double) cpu / elapsed,
              old.rssBytes(),
              current.rssBytes()));
    }
    return new Interval(
        continuing, added, previous.values().stream().map(Measurement::container).toList());
  }

  private static void require(boolean condition, String message) {
    if (!condition) {
      throw new IllegalStateException(message);
    }
  }

  /** Verifies that only the explicitly fenced or resumed projection containers change identity. */
  static Interval phaseInterval(
      Sample before, Sample after, boolean beforeFenced, boolean afterFenced) {
    final var interval = between(before, after);
    require(!interval.continuing().isEmpty(), "Missing continuing runtime measurements");
    require(
        interval.removed().stream().allMatch(owner -> PROJECTION.equals(owner.workload()))
            && interval.added().stream().allMatch(owner -> PROJECTION.equals(owner.workload())),
        "Non-projection runtime changed during phase");
    require(
        interval.removed().isEmpty() == (beforeFenced || !afterFenced)
            && interval.added().isEmpty() == (!beforeFenced || afterFenced),
        "Unexpected projection runtime transition");
    return interval;
  }

  record Container(String node, String pod, String uid, String workload, String name, String id) {}

  record Measurement(
      Container container, long cpuTimestamp, long cpuNanos, long memoryTimestamp, long rssBytes) {}

  record Sample(String startedAt, String observedAt, List<Measurement> measurements) {
    Sample {
      measurements = List.copyOf(measurements);
    }
  }

  record Delta(
      Container container,
      long elapsedNanos,
      long cpuDeltaNanos,
      double averageCpuCores,
      long rssBeforeBytes,
      long rssAfterBytes) {}

  record Interval(List<Delta> continuing, List<Container> added, List<Container> removed) {
    Interval {
      continuing = List.copyOf(continuing);
      added = List.copyOf(added);
      removed = List.copyOf(removed);
    }
  }
}
