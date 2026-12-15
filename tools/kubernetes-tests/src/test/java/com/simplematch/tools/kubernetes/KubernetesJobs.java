package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;

/** Uses the native terminal Job condition and collects diagnostics only on failure. */
final class KubernetesJobs {
  private KubernetesJobs() {}

  static JsonNode awaitComplete(KubernetesClient client, String name, VerificationContext run)
      throws Exception {
    try {
      final JsonNode terminal = awaitTerminal(client, name);
      requireOwnedJob(terminal, run);
      if (condition(terminal, "Failed")) {
        throw new IllegalStateException("Kubernetes Job failed: " + name);
      }
      return terminal;
    } catch (Exception primary) {
      captureFailure(client, name, run, primary);
      throw primary;
    }
  }

  private static JsonNode awaitTerminal(KubernetesClient client, String name) throws Exception {
    // kubectl wait for Complete alone cannot propagate a Failed terminal condition.
    final var budget = OperationBudget.start(Duration.ofMinutes(10));
    while (true) {
      final var job = client.readWithin(budget.remaining(Duration.ofSeconds(45)),
          "get", "job", name, "-o", "json");
      if (condition(job, "Complete") || condition(job, "Failed")) {
        return job;
      }
      Thread.sleep(budget.remaining(Duration.ofSeconds(1)));
    }
  }

  private static void captureFailure(KubernetesClient client, String name, VerificationContext run,
      Exception primary) {
    final boolean interrupted = Thread.interrupted();
    try {
      new KubernetesDiagnostics(client, run, Duration.ofSeconds(30))
          .job(client.readWithin(Duration.ofSeconds(10), "get", "job", name, "-o", "json"));
    } catch (Exception diagnostic) {
      primary.addSuppressed(diagnostic);
    } finally {
      if (interrupted || primary instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
    }
  }

  static String requireOwnedJob(JsonNode job, VerificationContext run) {
    final var uid = job.path("metadata").path("uid");
    if (!uid.isTextual() || uid.asText().isBlank()
        || !run.runId().equals(job.path("metadata").path("labels")
            .path(OwnedNamespace.OWNER_LABEL).asText())) {
      throw new IllegalStateException(
          "Job ownership changed: " + job.at("/metadata/name").asText());
    }
    return uid.asText();
  }

  static void requirePodOwner(JsonNode pod, String uid, String name) {
    final boolean owned = java.util.stream.StreamSupport.stream(
        pod.path("metadata").path("ownerReferences").spliterator(), false)
        .anyMatch(owner -> "Job".equals(owner.path("kind").asText())
            && uid.equals(owner.path("uid").asText()));
    if (!owned) {
      throw new IllegalStateException("Job Pod belongs to a replaced owner: " + name);
    }
  }

  static boolean condition(JsonNode job, String type) {
    return java.util.stream.StreamSupport.stream(
        job.path("status").path("conditions").spliterator(), false).anyMatch(value ->
        type.equals(value.path("type").asText()) && "True".equals(value.path("status").asText()));
  }
}
