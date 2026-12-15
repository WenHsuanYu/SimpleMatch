package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.util.List;
import java.util.Map;

/** Carries the validated scenario endpoint without coupling its probes to cluster creation. */
record KubernetesScenarioTarget(KubernetesClient client, String namespace,
    VerificationContext run, String namespaceUid, Map<String, String> replacements) {
  KubernetesScenarioTarget {
    replacements = Map.copyOf(replacements);
  }

  void create(JsonNode document) throws Exception {
    client.create(KubernetesDocuments.relocate(document, namespace, run.runId(), replacements));
  }

  void createAll(List<? extends JsonNode> documents) throws Exception {
    client.createAll(documents.stream().map(document ->
        KubernetesDocuments.relocate(document, namespace, run.runId(), replacements)).toList());
  }

  /** Waits for normal graceful scale-down in the private Kubernetes namespace. */
  void awaitNoPods(String workload) throws Exception {
    final String selector = "app.kubernetes.io/name=" + workload;
    client.execute("", Duration.ofSeconds(65), "wait", "--for=delete", "pods",
        "-l", selector, "--timeout=60s").checked();
    final var deployment = client.read("get", "deployment", workload, "-o", "json");
    final var pods = client.read("get", "pods", "-l", selector, "-o", "json").required("items");
    if (deployment.path("spec").path("replicas").asInt(-1) != 0
        || !pods.isArray() || !pods.isEmpty()) {
      throw new IllegalStateException("Workload has not reached zero Pods: " + workload);
    }
  }

  String gatewayPod() throws Exception {
    final var pods = client.read("get", "pods", "-l",
        "app.kubernetes.io/name=quickfix-gateway," + OwnedNamespace.OWNER_LABEL + "="
            + run.runId(), "-o", "json").path("items");
    if (pods.size() != 1 || pods.get(0).path("metadata").path("uid").asText().isBlank()) {
      throw new IllegalStateException("run-owned Gateway Pod identity is ambiguous or absent");
    }
    return pods.get(0).path("metadata").path("name").asText();
  }

  /** Reads the native runtime file configured on the observed Matching container. */
  JsonNode matchingRuntime(JsonNode pod) throws Exception {
    final String metrics = java.util.stream.StreamSupport.stream(
        pod.path("spec").path("containers").spliterator(), false)
        .filter(value -> "matching".equals(value.path("name").asText()))
        .flatMap(value -> java.util.stream.StreamSupport.stream(
            value.path("env").spliterator(), false))
        .filter(value -> "MATCHING_METRICS_PATH".equals(value.path("name").asText()))
        .map(value -> value.path("value").asText()).findFirst().orElseThrow();
    return client.read("exec", pod.required("metadata").required("name").asText(),
        "-c", "matching", "--", "cat", metrics);
  }
}
