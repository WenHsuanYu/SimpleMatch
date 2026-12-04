package com.simplematch.tools.kubernetes;

import java.util.List;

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
      observe();
    } catch (Exception failure) {
      throw new IllegalStateException("Local memory check failed at phase " + phase, failure);
    }
  }

  private void observe() throws Exception {
    ownership.docker().requireCurrent(docker);
    requireNamespace();
    final var pods = target.client().read("get", "pods", "-o", "json");
    final var jobs = target.client().read("get", "jobs", "-o", "json");
    final var nodes = target.client().read("get", "nodes", "-o", "json");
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
    LocalMemoryIncarnations.requireSame(pods, after);
    classify(observed);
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
