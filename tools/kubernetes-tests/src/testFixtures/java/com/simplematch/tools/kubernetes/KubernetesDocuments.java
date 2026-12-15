package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.Map;
import java.util.Set;

/** Applies run facts to canonical documents while preserving their workload policy. */
final class KubernetesDocuments {
  private static final Set<String> NAMESPACED = Set.of(
      "v1/ConfigMap", "v1/Secret", "v1/ServiceAccount", "v1/Service", "v1/Pod",
      "apps/v1/Deployment", "apps/v1/StatefulSet", "batch/v1/Job",
      "rbac.authorization.k8s.io/v1/Role", "rbac.authorization.k8s.io/v1/RoleBinding",
      "coordination.k8s.io/v1/Lease", "networking.k8s.io/v1/NetworkPolicy",
      "policy/v1/PodDisruptionBudget");

  private KubernetesDocuments() {}

  static ObjectNode relocate(JsonNode original, String namespace, String runId,
      Map<String, String> images) {
    if (!NAMESPACED.contains(original.path("apiVersion").asText()
        + "/" + original.path("kind").asText())) {
      throw new IllegalArgumentException("Scenario resources must be namespaced");
    }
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
        ((ObjectNode) document).put("image", replacement);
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

}
