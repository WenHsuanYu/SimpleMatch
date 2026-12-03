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
  private final KubernetesScenarioTarget target;
  private final KubernetesOwnership ownership;
  private final BoundedCommand docker;
  private final ObjectMapper json = new ObjectMapper();

  LocalMemoryEvidence(KubernetesSettings settings, KubernetesScenarioTarget target)
      throws Exception {
    this.target = target;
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

  /** Records kernel-backed memory measurements, FAIL or UNVERIFIED. */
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
    return classify(observed);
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
