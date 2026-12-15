package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.stream.StreamSupport;

/** Signals only a verified run-owned Matching task and checks its current process identity. */
final class KubernetesMatchingCrashSignal {
  private final KubernetesBusinessEnvironment.PublicOrder context;
  private final DockerContext docker;
  private final BoundedCommand commands;
  private final String pod;
  private final String podUid;
  private final String nodeId;
  private final String container;
  private final long pid;
  private final ObjectMapper json = new ObjectMapper();

  private KubernetesMatchingCrashSignal(
      KubernetesBusinessEnvironment.PublicOrder context, int partition) throws Exception {
    this.context = context;
    docker = context.settings().dockerContext();
    commands = docker.commands(context.settings().root());
    pod = "matching-" + partition;
    final var observed = context.target().client().read("get", "pod", pod, "-o", "json");
    podUid = observed.path("metadata").path("uid").asText();
    if (!context.target().run().runId().equals(observed.path("metadata").path("labels")
        .path(OwnedNamespace.OWNER_LABEL).asText()) || podUid.isBlank()) {
      throw new IllegalStateException("Matching fault Pod is not run-owned");
    }
    final String node = observed.path("spec").path("nodeName").asText();
    nodeId = commands.run(docker.command("inspect", "--type", "container", "--format",
        "{{.Id}}", node), "", Duration.ofSeconds(15)).checked().trim();
    if (!nodeId.matches("[0-9a-f]{64}")) {
      throw new IllegalStateException("Matching fault node identity is unavailable");
    }
    final String runtime = StreamSupport.stream(
        observed.path("status").path("containerStatuses").spliterator(), false)
        .filter(value -> "matching".equals(value.path("name").asText()))
        .map(value -> value.path("containerID").asText()).findFirst().orElseThrow();
    if (!runtime.matches("containerd://[0-9a-f]{64}")) {
      throw new IllegalStateException("Matching task has no exact containerd identity");
    }
    container = runtime.substring("containerd://".length());
    pid = inspect().path("info").path("pid").asLong();
    if (pid <= 0) {
      throw new IllegalStateException("Matching process is absent");
    }
  }

  /** Kills the exact observed task without using a graceful container stop. */
  static void crash(KubernetesBusinessEnvironment.PublicOrder context, int partition,
      String expectedPodUid, String expectedContainerId) throws Exception {
    final var matching = new KubernetesMatchingCrashSignal(context, partition);
    if (!matching.podUid.equals(expectedPodUid)
        || !("containerd://" + matching.container).equals(expectedContainerId)) {
      throw new IllegalStateException("Matching owner changed before abrupt fault injection");
    }
    matching.kill(OperationBudget.start(Duration.ofSeconds(20)));
  }

  private JsonNode inspect() throws Exception {
    return inspect(Duration.ofSeconds(15));
  }

  private JsonNode inspect(Duration budget) throws Exception {
    final var status = json.readTree(commands.run(docker.command("exec", nodeId,
        "crictl", "inspect", container), "", budget).checked());
    final var running = status.path("status");
    final var labels = running.path("labels");
    if (!container.equals(running.path("id").asText())
        || !"CONTAINER_RUNNING".equals(running.path("state").asText())
        || !"matching".equals(running.path("metadata").path("name").asText())
        || !podUid.equals(labels.path("io.kubernetes.pod.uid").asText())
        || !pod.equals(labels.path("io.kubernetes.pod.name").asText())
        || !context.target().namespace().equals(
            labels.path("io.kubernetes.pod.namespace").asText())) {
      throw new IllegalStateException("Matching task no longer belongs to the selected Pod");
    }
    return status;
  }

  private void kill(OperationBudget budget) throws Exception {
    final var namespace = context.target().client().read("get", "namespace",
        context.target().namespace(), "-o", "json");
    if (!context.target().namespaceUid().equals(namespace.path("metadata").path("uid").asText())
        || !context.target().run().runId().equals(namespace.path("metadata").path("labels")
            .path(OwnedNamespace.OWNER_LABEL).asText())) {
      throw new IllegalStateException("Matching namespace identity changed before signal");
    }
    if (inspect(budget.remaining()).path("info").path("pid").asLong() != pid) {
      throw new IllegalStateException(
          "The Matching task PID differs from the recorded value. "
              + "Sending a signal is blocked.");
    }
    commands.run(docker.command("exec", nodeId, "ctr", "--namespace", "k8s.io",
        "tasks", "kill", "--signal", "SIGKILL", container), "", budget.remaining()).checked();
  }

}
