package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/** Collects only bounded current namespace, failing workload and Job observations. */
final class KubernetesDiagnostics {
  private final KubernetesClient client;
  private final VerificationContext run;
  private final OperationBudget budget;
  private final List<Exception> failures = new ArrayList<>();
  private boolean interrupted;

  KubernetesDiagnostics(KubernetesClient client, VerificationContext run, Duration budget) {
    this.client = client;
    this.run = run;
    this.budget = OperationBudget.start(budget);
  }

  static void collect(KubernetesClient client, VerificationContext run) throws Exception {
    final var diagnostics = new KubernetesDiagnostics(client, run, Duration.ofSeconds(90));
    try {
      diagnostics.collect();
    } finally {
      if (diagnostics.interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  private void collect() throws Exception {
    attempt(this::controlPlane);
    attempt(() -> {
      final var pods = query(List.of("get", "pods", "-o", "json"));
      for (var pod : pods.path("items")) {
        if (run.runId().equals(pod.path("metadata").path("labels")
            .path(OwnedNamespace.OWNER_LABEL).asText())
            && pod.path("metadata").path("ownerReferences").findValuesAsText("kind")
                .stream().noneMatch("Job"::equals)) {
          attempt(() -> log(pod, "diagnostics-" + pod.path("metadata").path("name").asText()));
        }
      }
    });
    attempt(() -> {
      for (var job : query(List.of("get", "jobs", "-o", "json")).path("items")) {
        if (run.runId().equals(job.path("metadata").path("labels")
            .path(OwnedNamespace.OWNER_LABEL).asText())) {
          attempt(() -> job(job));
        }
      }
    });
    if (!failures.isEmpty()) {
      final Exception first = failures.get(0);
      failures.stream().skip(1).forEach(first::addSuppressed);
      throw first;
    }
  }

  /** Retains failing or restarted control-plane component logs before node removal. */
  void controlPlane() throws Exception {
    final var pods = query(List.of("get", "pods", "--namespace=kube-system",
        "-l", "tier=control-plane", "-o", "json"));
    for (var pod : pods.path("items")) {
      final boolean ready = java.util.stream.StreamSupport.stream(
          pod.path("status").path("conditions").spliterator(), false)
          .anyMatch(condition -> "Ready".equals(condition.path("type").asText())
              && "True".equals(condition.path("status").asText()));
      final boolean restarted = java.util.stream.StreamSupport.stream(
          pod.path("status").path("containerStatuses").spliterator(), false)
          .anyMatch(container -> container.path("restartCount").asInt() > 0);
      if (!ready || restarted) {
        final String name = pod.path("metadata").path("name").asText();
        attempt(() -> log(pod, "diagnostics-control-" + name));
      }
    }
  }

  JsonNode job(JsonNode job) throws Exception {
    final String name = job.path("metadata").path("name").asText();
    final String uid = job.path("metadata").path("uid").asText();
    if (uid.isBlank() || !run.runId().equals(job.path("metadata").path("labels")
        .path(OwnedNamespace.OWNER_LABEL).asText())) {
      throw new IllegalStateException("Job diagnostic ownership changed: " + name);
    }
    final var pods = query(List.of("get", "pods", "-l", "job-name=" + name, "-o", "json"));
    for (var pod : pods.path("items")) {
      requirePodOwner(pod, uid, name);
      if ("Failed".equals(pod.path("status").path("phase").asText())
          || (!KubernetesJobs.condition(job, "Complete")
              && !"Succeeded".equals(pod.path("status").path("phase").asText()))) {
        log(pod, name + "-" + pod.path("metadata").path("name").asText());
      }
    }
    return pods;
  }

  private static void requirePodOwner(JsonNode pod, String uid, String name) {
    final boolean owned = java.util.stream.StreamSupport.stream(
        pod.path("metadata").path("ownerReferences").spliterator(), false)
        .anyMatch(owner -> "Job".equals(owner.path("kind").asText())
          && uid.equals(owner.path("uid").asText()));
    if (!owned) {
      throw new IllegalStateException("Job Pod belongs to a replaced owner: " + name);
    }
  }

  private void log(JsonNode pod, String file) throws Exception {
    for (String field : List.of("initContainerStatuses", "containerStatuses")) {
      for (var status : pod.path("status").path(field)) {
        final String container = status.path("name").asText();
        if (status.path("state").has("running") || status.path("state").has("terminated")) {
          containerLog(pod, container, false, file);
        }
        if (status.path("lastState").has("terminated")) {
          containerLog(pod, container, true, file);
        }
      }
    }
  }

  private void containerLog(JsonNode pod, String container, boolean previous, String file)
      throws Exception {
    final var arguments = new ArrayList<>(List.of("logs",
        pod.path("metadata").path("name").asText(), "--container", container,
        "--previous=" + previous, "--prefix=true", "--tail=250", "--limit-bytes=131072"));
    final String namespace = pod.path("metadata").path("namespace").asText();
    if (!namespace.isBlank()) {
      arguments.add("--namespace=" + namespace);
    }
    final var result = client.execute("", budget.remaining(Duration.ofSeconds(15)),
        arguments.toArray(String[]::new));
    Files.writeString(run.evidence().resolve(file + ".log"),
        "container=" + container + " previous=" + previous + "\n"
            + DiagnosticText.redact(result.output() + result.error()),
        StandardOpenOption.CREATE, StandardOpenOption.APPEND, LinkOption.NOFOLLOW_LINKS);
    result.checked();
  }

  private JsonNode query(List<String> arguments) throws Exception {
    return client.readWithin(budget.remaining(Duration.ofSeconds(15)),
        arguments.toArray(String[]::new));
  }

  private void attempt(Observation observation) {
    try {
      observation.collect();
    } catch (Exception failure) {
      interrupted |= Thread.interrupted() || failure instanceof InterruptedException;
      failures.add(failure);
    }
  }

  @FunctionalInterface
  private interface Observation {
    void collect() throws Exception;
  }
}
