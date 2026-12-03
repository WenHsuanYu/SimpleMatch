package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Applies run facts to canonical documents while preserving their workload policy. */
final class KubernetesDocuments {
  private KubernetesDocuments() {}

  static ObjectNode relocate(JsonNode original, String namespace, String runId,
      Map<String, String> images) {
    final ObjectNode document = original.deepCopy();
    document.withObject("metadata").put("namespace", namespace)
        .withObject("labels").put(OwnedNamespace.OWNER_LABEL, runId);
    if ("RoleBinding".equals(document.path("kind").asText())) {
      for (var subject : document.path("subjects")) {
        ((ObjectNode) subject).put("namespace", namespace);
      }
    }
    if (document.path("spec").path("template").isObject()) {
      document.withObject("spec").withObject("template").withObject("metadata")
          .withObject("labels").put(OwnedNamespace.OWNER_LABEL, runId);
    }
    replaceImages(document, images);
    return document;
  }

  private static void replaceImages(JsonNode document, Map<String, String> images) {
    if (document.isObject() && document.has("image")) {
      final String current = document.path("image").asText();
      final String replacement = images.get(current);
      if (replacement != null) {
        ((ObjectNode) document).put("image", replacement).put("imagePullPolicy", "Never");
      }
    }
    for (JsonNode child : document) {
      replaceImages(child, images);
    }
  }

  static ObjectNode data(String kind, String name, Map<String, String> values) {
    return new ObjectMapper().valueToTree(Map.of("apiVersion", "v1", "kind", kind,
        "metadata", Map.of("name", name), "immutable", true,
        "Secret".equals(kind) ? "stringData" : "data", values));
  }

  /** Includes the bounded memory declaration for a transient run-owned image probe. */
  static ObjectNode imageProbe(String name, String node, String image, List<String> command) {
    // The Paketo CNB launcher reserves JVM threads, metaspace and code cache before main().
    // Its observed fixed 681920K reservation cannot start under the generic 512Mi probe cap.
    final String memoryLimit = !command.isEmpty()
        && "/cnb/lifecycle/launcher".equals(command.getFirst()) ? "1Gi" : "512Mi";
    return new ObjectMapper().valueToTree(Map.of("apiVersion", "v1", "kind", "Pod", "metadata",
        Map.of("name", name), "spec", Map.of("nodeName", node, "restartPolicy", "Never",
            "activeDeadlineSeconds", 120, "automountServiceAccountToken", false,
            "containers", List.of(Map.of("name", "probe", "image", image,
                "imagePullPolicy", "Never", "command", command,
                "resources", Map.of("requests", Map.of("cpu", "50m", "memory", "128Mi"),
                    "limits", Map.of("cpu", "500m", "memory", memoryLimit)))))));
  }

  /** Proves the dedicated Temurin runtime executes Java, not a no-op shell. */
  static List<String> executionProbeCommand(String image) {
    if (image.startsWith("simplematch/unified-market-data:")) {
      return List.of("/opt/java/openjdk/bin/java", "-version");
    }
    // CNB's direct strategy avoids requiring Bash in the tiny Spring run images.
    return Set.of(
        "account-service", "risk-service", "persistence", "quickfix-gateway",
        "market-data-projection", "marketdata-streamer", "query-service").stream()
        .anyMatch(service -> image.startsWith("simplematch/" + service + ":"))
        ? List.of("/cnb/lifecycle/launcher", "--", "java", "-version")
        : List.of("/bin/sh", "-c", "true");
  }
}
