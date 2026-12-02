package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Reads exact CRI container identities and corresponding kernel/JVM resource evidence. */
final class LocalMemoryContainers {
  private static final Duration COMMAND = Duration.ofSeconds(20);
  private final KubernetesOwnership ownership;
  private final BoundedCommand docker;
  private final ObjectMapper json = new ObjectMapper();
  private final Map<String, String> nodeIds = new HashMap<>();

  LocalMemoryContainers(KubernetesOwnership ownership, BoundedCommand docker) {
    this.ownership = ownership;
    this.docker = docker;
  }

  List<LocalMemoryEvidence.ContainerMemory> measure(JsonNode pods, LocalMemoryBudget.Live live)
      throws Exception {
    final var expected = new HashMap<String, LocalMemoryBudget.PodMemory>();
    for (var pod : live.pods()) {
      expected.put(pod.uid(), pod);
    }
    final var samples = new ArrayList<LocalMemoryEvidence.ContainerMemory>();
    for (var pod : pods.path("items")) {
      final var owner = expected.get(pod.at("/metadata/uid").asText());
      if (owner != null) {
        samplePod(pod, owner, samples);
      }
    }
    return List.copyOf(samples);
  }

  private void samplePod(JsonNode pod, LocalMemoryBudget.PodMemory owner,
      List<LocalMemoryEvidence.ContainerMemory> samples) throws Exception {
    final String node = nodeId(owner.node());
    final var statuses = pod.at("/status/containerStatuses");
    final var declared = pod.at("/spec/containers");
    if (!LocalMemoryContainerInventory.complete(statuses, declared)) {
      samples.add(unverified(owner, "", "", "incomplete container inventory"));
      return;
    }
    final var names = LocalMemoryContainerInventory.declaredNames(declared);
    includeSidecarLimitations(pod, owner, samples);
    for (var status : statuses) {
      final String name = status.path("name").asText();
      final String id = status.path("containerID").asText();
      if (!LocalMemoryContainerInventory.validLiveContainer(status, names)) {
        samples.add(unverified(owner, name, id, "container runtime identity is unavailable"));
      } else {
        samples.add(sampleContainer(pod, owner, declared, status, node));
      }
    }
    if (!names.isEmpty()) {
      throw new IllegalStateException("Live memory sample omitted a declared container");
    }
  }

  private static void includeSidecarLimitations(JsonNode pod, LocalMemoryBudget.PodMemory owner,
      List<LocalMemoryEvidence.ContainerMemory> samples) {
    for (var container : pod.at("/spec/initContainers")) {
      if ("Always".equals(container.path("restartPolicy").asText())) {
        samples.add(unverified(owner, container.path("name").asText(), "",
            "restartable init sidecar needs separate memory identity"));
      }
    }
  }

  private LocalMemoryEvidence.ContainerMemory sampleContainer(JsonNode pod,
      LocalMemoryBudget.PodMemory owner, JsonNode declared, JsonNode status, String node)
      throws Exception {
    final String name = status.path("name").asText();
    final String id = status.path("containerID").asText();
    try {
      final String runtime = id.substring("containerd://".length());
      final var info = json.readTree(nodeCommand(node, LocalMemoryCriCommand.inspect(runtime)));
      final long pid = info.at("/info/pid").asLong(0);
      if (pid <= 0) {
        throw new IllegalStateException("CRI container PID is unavailable");
      }
      final var cgroup = cgroup(node, pid);
      final long declaredLimit = LocalMemoryBudget.bytes(declaredLimit(declared, name));
      if (cgroup.limitBytes() != declaredLimit) {
        throw new LocalMemoryBudget.ActualFailure(
            "Container cgroup limit differs from declared Kubernetes memory limit");
      }
      final var process = LocalMemoryLinuxMetrics.processMemory(
          nodeCommand(node, "cat", "/proc/" + pid + "/status"));
      final String workload = pod.at("/metadata/labels/app.kubernetes.io~1name").asText();
      final var jvm = jvmReport(node, runtime, workload);
      return new LocalMemoryEvidence.ContainerMemory(owner.name(), owner.uid(), owner.node(),
          name, id, "UNVERIFIED".equals(jvm.status()) ? "UNVERIFIED" : "MEASURED",
          jvm.limitation(), cgroup, process, jvm.status(),
          jvm.heap(), jvm.nativeMemory());
    } catch (LocalMemoryBudget.ActualFailure actual) {
      throw actual;
    } catch (Exception unreadable) {
      return unverified(owner, name, id, DiagnosticText.failure(unreadable));
    }
  }

  private LocalMemoryEvidence.CgroupMemory cgroup(String node, long pid) throws Exception {
    final String path = LocalMemoryLinuxMetrics.cgroupPath(
        nodeCommand(node, "cat", "/proc/" + pid + "/cgroup"));
    return LocalMemoryLinuxMetrics.parseCgroup(
        nodeCommand(node, "cat", path + "/memory.current"),
        nodeCommand(node, "cat", path + "/memory.peak"),
        nodeCommand(node, "cat", path + "/memory.max"),
        nodeCommand(node, "cat", path + "/memory.events"));
  }

  private JvmReport jvmReport(String node, String runtime, String workload) throws Exception {
    if (!LocalMemoryContainerInventory.requiresJvmEvidence(workload)) {
      return new JvmReport("NOT_APPLICABLE", "", "", "");
    }
    try {
      final String heap = nodeCommand(node, "crictl", "exec", runtime,
          "jcmd", "1", "GC.heap_info");
      final String nativeInfo = nodeCommand(node, "crictl", "exec", runtime,
          "jcmd", "1", "VM.native_memory", "summary");
      final boolean observed = !heap.isBlank() && !nativeInfo.isBlank()
          && !nativeInfo.contains("Native memory tracking is not enabled");
      return new JvmReport(observed ? "MEASURED" : "UNVERIFIED",
          observed ? "" : "JVM heap/native indicators unavailable",
          DiagnosticText.redact(heap), DiagnosticText.redact(nativeInfo));
    } catch (Exception unavailable) {
      return new JvmReport("UNVERIFIED", DiagnosticText.failure(unavailable), "", "");
    }
  }

  private String nodeId(String node) throws Exception {
    if (nodeIds.containsKey(node)) {
      return nodeIds.get(node);
    }
    final String id = docker.run(ownership.docker().context().command("inspect", "--format",
        "{{.Id}}", node), "", COMMAND).checked().trim();
    if (!ownership.cluster().nodeIds().contains(id)) {
      throw new IllegalStateException("Memory sample node is not owned by disposable cluster");
    }
    nodeIds.put(node, id);
    return id;
  }

  private String nodeCommand(String node, String... arguments) throws Exception {
    final var command = new ArrayList<String>();
    command.add("exec");
    command.add(node);
    command.addAll(List.of(arguments));
    return docker.run(ownership.docker().context().command(command.toArray(String[]::new)),
        "", COMMAND).checked();
  }

  private static String declaredLimit(JsonNode containers, String name) {
    for (var container : containers) {
      if (name.equals(container.path("name").asText())) {
        return container.at("/resources/limits/memory").asText();
      }
    }
    throw new IllegalStateException("Container limit owner absent from Pod declaration");
  }

  private static LocalMemoryEvidence.ContainerMemory unverified(
      LocalMemoryBudget.PodMemory owner, String name, String id, String why) {
    return new LocalMemoryEvidence.ContainerMemory(owner.name(), owner.uid(), owner.node(),
        name, id, "UNVERIFIED", why, null, null, "UNVERIFIED", "", "");
  }

  private record JvmReport(String status, String limitation, String heap, String nativeMemory) {}
}
