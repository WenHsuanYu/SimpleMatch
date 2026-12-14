package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.time.Duration;
import java.util.Map;

/** Proves a missing run-owned runtime Secret blocks a replacement Risk writer. */
final class KubernetesRiskCredentialDenial {
  private static final String SECRET = "risk-service-secrets";
  private static final String SERVICE = "risk-service";
  private final KubernetesScenarioTarget target;

  KubernetesRiskCredentialDenial(KubernetesScenarioTarget target) {
    this.target = java.util.Objects.requireNonNull(target);
  }

  String verify() throws Exception {
    final JsonNode original = requireSingleReadyRiskPod();
    final String oldUid = original.required("metadata").required("uid").asText();
    if (oldUid.isBlank() || !referencesRuntimeSecret(original)) {
      throw new IllegalStateException("Risk Pod lacks its mandatory runtime Secret reference");
    }
    final String observed = target.client().run("", "get", "secret", SECRET, "-o",
        "jsonpath={.metadata.uid}{\"\\n\"}{.metadata.resourceVersion}{\"\\n\"}"
            + "{.metadata.labels.simplematch\\.io/verification-run}");
    final var preconditions = secretDeletionPreconditions(observed, target.run().runId());

    // Immutable Secrets can remain cached on a node while an old Pod references them.
    // End the old Pod's lifetime before removing the Secret or admitting a replacement.
    final String deploymentUid = scale(1, 0, null);
    target.awaitNoPods(SERVICE);
    delete("secrets", SECRET, preconditions);
    if (!target.client().run("", "get", "secret", SECRET, "--ignore-not-found",
        "-o", "name").isBlank()) {
      throw new IllegalStateException("Risk runtime Secret still exists");
    }
    scale(0, 1, deploymentUid);
    final long deadline = System.nanoTime() + Duration.ofSeconds(75).toNanos();
    while (System.nanoTime() < deadline) {
      final JsonNode pods = riskPods().path("items");
      if (pods.size() == 1) {
        final JsonNode replacement = pods.get(0);
        if (!oldUid.equals(replacement.at("/metadata/uid").asText()) && isReady(replacement)) {
          throw new AssertionError("Replacement Risk writer became Ready without credentials");
        }
        final JsonNode deployment = target.client()
            .read("get", "deployment", SERVICE, "-o", "json");
        if (isDeniedReplacement(replacement, oldUid)
            && deployment.path("status").path("availableReplicas").asInt() == 0) {
          final String replacementUid = replacement.at("/metadata/uid").asText();
          Files.write(target.run().evidence().resolve("risk-missing-credential-denial.json"),
              new ObjectMapper().writeValueAsBytes(Map.of(
                  "removedRunOwnedSecret", SECRET,
                  "previousPodUid", oldUid,
                  "replacementPodUid", replacementUid,
                  "waitingReason", "CreateContainerConfigError",
                  "restartCount", 0,
                  "ready", false,
                  "availableReplicas", 0)));
          return replacementUid;
        }
      }
      Thread.sleep(250);
    }
    throw new AssertionError("Risk writer did not fail closed when its runtime Secret was removed");
  }

  /** Continues a full Local run only after denial and exact run-generated credential recovery. */
  void verifyAndRestore(JsonNode generatedSecret) throws Exception {
    if (!"Secret".equals(generatedSecret.path("kind").asText())
        || !SECRET.equals(generatedSecret.at("/metadata/name").asText())
        || !generatedSecret.path("immutable").asBoolean()
        || generatedSecret.at("/stringData/postgres_dsn").asText().isBlank()) {
      throw new IllegalArgumentException("Expected the generated immutable Risk credential");
    }
    final String deniedUid = verify();
    // Create, never overwrite: an unexpected intervening Secret fails the run.
    target.create(generatedSecret);
    target.client().execute("", Duration.ofMinutes(11), "rollout", "status",
        "deployment/" + SERVICE, "--timeout=600s").checked();
    final JsonNode restored = requireSingleReadyRiskPod();
    if (!deniedUid.equals(restored.at("/metadata/uid").asText())) {
      throw new IllegalStateException("Credential recovery did not start the denied replacement");
    }
    Files.write(target.run().evidence().resolve("risk-credential-restored.json"),
        new ObjectMapper().writeValueAsBytes(Map.of("replacementPodUid", deniedUid,
            "ready", true, "restoredRunOwnedSecret", SECRET)));
  }

  static Map<String, String> secretDeletionPreconditions(String observation, String runId) {
    final String[] fields = observation.split("\\R", -1);
    if (fields.length != 3 || fields[0].isBlank() || fields[1].isBlank()
        || runId.isBlank() || !runId.equals(fields[2])) {
      throw new IllegalStateException("Risk runtime credential ownership is not established");
    }
    return Map.of("uid", fields[0], "resourceVersion", fields[1]);
  }

  private String scale(int current, int next, String expectedUid) throws Exception {
    final var deployment = target.client().read("get", "deployment", SERVICE, "-o", "json");
    final String uid = deployment.at("/metadata/uid").asText();
    final String version = deployment.at("/metadata/resourceVersion").asText();
    if (uid.isBlank() || version.isBlank()
        || !target.run().runId().equals(deployment.path("metadata").path("labels")
            .path(OwnedNamespace.OWNER_LABEL).asText())
        || (expectedUid != null && !expectedUid.equals(uid))) {
      throw new IllegalStateException("Risk deployment ownership changed");
    }
    target.client().run("", "scale", "deployment/" + SERVICE,
        "--current-replicas=" + current, "--replicas=" + next,
        "--resource-version=" + version);
    return uid;
  }

  private void delete(String resource, String name, Map<String, String> preconditions)
      throws Exception {
    final var options = Map.of("apiVersion", "v1", "kind", "DeleteOptions",
        "preconditions", preconditions);
    target.client().run(new ObjectMapper().writeValueAsString(options), "delete", "--raw",
        "/api/v1/namespaces/" + target.namespace() + "/" + resource + "/" + name, "-f", "-");
  }

  private JsonNode requireSingleReadyRiskPod() throws Exception {
    final JsonNode pods = riskPods().path("items");
    if (pods.size() != 1 || !isReady(pods.get(0))) {
      throw new IllegalStateException("Expected one Ready run-owned Risk Pod");
    }
    return pods.get(0);
  }

  private JsonNode riskPods() throws Exception {
    return target.client().read(
        "get", "pods", "-l",
        "app.kubernetes.io/name=" + SERVICE + ","
            + OwnedNamespace.OWNER_LABEL + "=" + target.run().runId(),
        "-o", "json");
  }

  private static boolean referencesRuntimeSecret(JsonNode pod) {
    for (JsonNode container : pod.path("spec").path("containers")) {
      if (!SERVICE.equals(container.path("name").asText())) {
        continue;
      }
      for (JsonNode entry : container.path("env")) {
        if ("SIMPLEMATCH_POSTGRES_DSN".equals(entry.path("name").asText())
            && SECRET.equals(entry.at("/valueFrom/secretKeyRef/name").asText())
            && "postgres_dsn".equals(entry.at("/valueFrom/secretKeyRef/key").asText())) {
          return true;
        }
      }
    }
    return false;
  }

  private static boolean isReady(JsonNode pod) {
    for (JsonNode condition : pod.path("status").path("conditions")) {
      if ("Ready".equals(condition.path("type").asText())
          && "True".equals(condition.path("status").asText())) {
        return true;
      }
    }
    return false;
  }

  static boolean isDeniedReplacement(JsonNode pod, String previousUid) {
    final String uid = pod.path("metadata").path("uid").asText();
    if (uid.isBlank() || uid.equals(previousUid) || isReady(pod)) {
      return false;
    }
    for (JsonNode container : pod.path("status").path("containerStatuses")) {
      if (SERVICE.equals(container.path("name").asText())) {
        return "CreateContainerConfigError".equals(
                container.at("/state/waiting/reason").asText())
            && container.at("/state/waiting/message").asText()
                .contains("secret \"" + SECRET + "\" not found")
            && container.path("restartCount").isIntegralNumber()
            && container.path("restartCount").asInt() == 0
            && container.path("ready").isBoolean()
            && !container.path("ready").asBoolean()
            && !container.path("started").asBoolean()
            && container.path("containerID").asText().isEmpty()
            && container.path("lastState").isEmpty();
      }
    }
    return false;
  }
}
