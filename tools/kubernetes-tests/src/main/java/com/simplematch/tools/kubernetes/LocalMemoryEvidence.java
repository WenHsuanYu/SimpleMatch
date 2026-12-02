package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Captures immutable, identity-checked Local resource evidence at declared phase boundaries. */
final class LocalMemoryEvidence {
  enum JvmPolicy {
    STRICT,
    FOCUSED_JVM_TOOL_LIMITATION,
    FOCUSED_JVM_DIAGNOSTIC_LIMITATION
  }

  private final KubernetesScenarioTarget target;
  private final KubernetesOwnership ownership;
  private final BoundedCommand docker;
  private final JvmPolicy jvmPolicy;
  private final ObjectMapper json = new ObjectMapper();

  LocalMemoryEvidence(KubernetesSettings settings, KubernetesScenarioTarget target)
      throws Exception {
    this(settings, target, JvmPolicy.STRICT);
  }

  LocalMemoryEvidence(KubernetesSettings settings, KubernetesScenarioTarget target,
      JvmPolicy jvmPolicy)
      throws Exception {
    this.target = target;
    this.jvmPolicy = java.util.Objects.requireNonNull(jvmPolicy);
    ownership = KubernetesOwnership.read(target.run().evidence().resolve("ownership.json"),
        settings.coordination());
    if (settings.mode() != KindMode.DISPOSABLE || ownership.mode() != KindMode.DISPOSABLE
        || !ownership.cluster().created() || !ownership.cluster().prepared()
        || !ownership.runId().equals(target.run().runId())
        || !ownership.namespace().equals(target.namespace())
        || !ownership.cluster().name().equals(KindMode.DISPOSABLE.cluster(ownership.runId()))) {
      throw new IllegalStateException("Local memory sampling requires its original disposable run");
    }
    docker = ownership.docker().context().commands(settings.root());
  }

  /** Records MEASURED, explicitly partial JVM diagnostics, FAIL or UNVERIFIED. */
  void sample(String phase) throws Exception {
    if (!phase.matches("[a-z][a-z0-9-]{0,70}")) {
      throw new IllegalArgumentException("Invalid Local memory observation phase");
    }
    final Map<String, Object> report = new HashMap<>();
    report.put("schema_version", 1);
    report.put("run_id", target.run().runId());
    report.put("namespace", target.namespace());
    report.put("phase", phase);
    report.put("started_at", Instant.now().toString());
    Exception failure = null;
    try {
      report.put("status", observe(report));
    } catch (Exception cause) {
      failure = cause;
      report.put("status", cause instanceof LocalMemoryBudget.ActualFailure
          ? "FAIL" : "UNVERIFIED");
      report.put("failure", DiagnosticText.failure(cause));
    } finally {
      report.put("observed_at", Instant.now().toString());
      Files.write(target.run().evidence().resolve("local-memory-" + phase + ".json"),
          json.writeValueAsBytes(report), StandardOpenOption.CREATE_NEW);
    }
    if (failure != null) {
      throw failure;
    }
  }

  private String observe(Map<String, Object> report) throws Exception {
    ownership.docker().requireCurrent(docker);
    requireNamespace();
    // /proc/meminfo belongs to this verifier host, which may differ from the Docker daemon.
    report.put("verifier_host_memory", LocalMemoryLinuxMetrics.hostMemory(
        Files.readString(Path.of("/proc/meminfo"))));
    final String dockerTotal = docker.run(ownership.docker().context().command(
        "info", "--format", "{{.MemTotal}}"), "", Duration.ofSeconds(20)).checked().strip();
    if (!dockerTotal.matches("[0-9]+") || Long.parseLong(dockerTotal) <= 0) {
      throw new IllegalStateException("Docker host memory capacity is unavailable");
    }
    report.put("docker_host_memory_total_bytes", Long.parseLong(dockerTotal));
    final var pods = target.client().read("get", "pods", "-o", "json");
    final var jobs = target.client().read("get", "jobs", "-o", "json");
    final var nodes = target.client().read("get", "nodes", "-o", "json");
    final var allPods = target.client().read("get", "pods", "--all-namespaces", "-o", "json");
    final var live = LocalMemoryBudget.live(pods, jobs, nodes, allPods,
        target.namespace(), target.run().runId());
    report.put("declarations", live);
    if (live.pods().isEmpty()) {
      throw new IllegalStateException("No active run-owned Pod memory to certify");
    }
    final var observed = new LocalMemoryContainers(ownership, docker).measure(pods, live);
    report.put("containers", observed);
    ownership.docker().requireCurrent(docker);
    requireNamespace();
    final var after = target.client().read("get", "pods", "-o", "json");
    LocalMemoryIncarnations.requireSame(pods, after);
    return classify(observed, jvmPolicy);
  }

  /** A focused #270 run may retain an explicit JVM-tool limitation, never missing core metrics. */
  static String classify(List<ContainerMemory> containers, JvmPolicy policy) {
    if (containers.isEmpty()) {
      throw new IllegalStateException("No container memory observations were recorded");
    }
    boolean partialJvm = false;
    for (var container : containers) {
      requireCoreEvidence(container);
      if ("MEASURED".equals(container.status())) {
        requireCompleteJvmEvidence(container);
        continue;
      }
      if (!isKnownMissingJvmTool(container, policy)
          && !isKnownDisabledNmt(container, policy)) {
        throw new IllegalStateException("Local container memory evidence UNVERIFIED");
      }
      partialJvm = true;
    }
    return partialJvm ? "PARTIAL_JVM_UNVERIFIED" : "MEASURED";
  }

  private static void requireCoreEvidence(ContainerMemory container) {
    if (container.cgroup() == null || container.process() == null) {
      throw new IllegalStateException("Local container memory evidence UNVERIFIED");
    }
  }

  private static void requireCompleteJvmEvidence(ContainerMemory container) {
    if (!"MEASURED".equals(container.jvmStatus())
        && !"NOT_APPLICABLE".equals(container.jvmStatus())) {
      throw new IllegalStateException("Measured container has unverified JVM diagnostics");
    }
  }

  private static boolean isKnownMissingJvmTool(ContainerMemory container, JvmPolicy policy) {
    return policy != JvmPolicy.STRICT
        && "UNVERIFIED".equals(container.status())
        && "UNVERIFIED".equals(container.jvmStatus())
        && isExactMissingJvmCommand(container.limitation());
  }

  private static boolean isKnownDisabledNmt(ContainerMemory container, JvmPolicy policy) {
    return policy == JvmPolicy.FOCUSED_JVM_DIAGNOSTIC_LIMITATION
        && "kafka-connect".equals(container.container())
        && "UNVERIFIED".equals(container.status())
        && "UNVERIFIED".equals(container.jvmStatus())
        && "JVM heap/native indicators unavailable".equals(container.limitation())
        && container.jvmHeapInfo() != null
        && container.jvmHeapInfo().startsWith("1:\n")
        && container.jvmHeapInfo().contains("heap")
        && container.jvmNativeMemory() != null
        && "1:\nNative memory tracking is not enabled".equals(
            container.jvmNativeMemory().strip());
  }

  private static boolean isExactMissingJvmCommand(String limitation) {
    if (limitation == null || !limitation.startsWith(
        "java.io.IOException: command failed with exit 1: ")
        || !limitation.contains("OCI runtime exec failed:")) {
      return false;
    }
    final String lastLine = limitation.stripTrailing();
    return lastLine.endsWith("exec: \\\"jcmd\\\": executable file not found in $PATH\"")
        || lastLine.endsWith("exec: \"jcmd\": executable file not found in $PATH");
  }

  private void requireNamespace() throws Exception {
    final var metadata = target.client().read("get", "namespace", target.namespace(),
        "-o", "json").path("metadata");
    if (!ownership.namespaceUid().equals(metadata.path("uid").asText())
        || !ownership.runId().equals(metadata.path("labels")
            .path(OwnedNamespace.OWNER_LABEL).asText())) {
      throw new IllegalStateException("Memory sample namespace ownership changed");
    }
  }

  static String cgroupPath(String observed) {
    return LocalMemoryLinuxMetrics.cgroupPath(observed);
  }

  static CgroupMemory parseCgroup(String current, String peak, String limit, String events) {
    return LocalMemoryLinuxMetrics.parseCgroup(current, peak, limit, events);
  }

  record CgroupMemory(long currentBytes, long peakBytes, long limitBytes,
      long highEventCount, long oomKillCount) {}

  record ProcessMemory(long rssBytes, long rssHighWaterBytes) {}

  record ContainerMemory(String pod, String podUid, String node, String container,
      String containerId, String status, String limitation, CgroupMemory cgroup,
      ProcessMemory process, String jvmStatus, String jvmHeapInfo, String jvmNativeMemory) {}
}
