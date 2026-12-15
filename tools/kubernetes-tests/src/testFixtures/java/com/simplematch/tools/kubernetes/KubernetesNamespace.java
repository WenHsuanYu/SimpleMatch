package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;

/** Captures the namespace identity used by the business scenarios. */
final class KubernetesNamespace {
  private final KubernetesClient client;
  private final String name;
  private final String runId;
  private String uid = "";

  KubernetesNamespace(KubernetesClient client, String name, String runId) {
    this.client = client;
    this.name = name;
    this.runId = runId;
  }

  void create() throws Exception {
    final var created =
        client.createNamespace(
            new ObjectMapper()
                .valueToTree(
                    Map.of(
                        "apiVersion",
                        "v1",
                        "kind",
                        "Namespace",
                        "metadata",
                        Map.of(
                            "name", name, "labels", Map.of(OwnedNamespace.OWNER_LABEL, runId)))));
    final var metadata = created.path("metadata");
    final var creationUidValue = metadata.path("uid");
    final String creationUid = creationUidValue.asText();
    if (!"Namespace".equals(created.path("kind").asText())
        || !name.equals(metadata.path("name").asText())
        || !runId.equals(metadata.path("labels").path(OwnedNamespace.OWNER_LABEL).asText())
        || !creationUidValue.isTextual()
        || creationUid.isBlank()) {
      throw new IllegalStateException("Kubernetes namespace creation UID or ownership is missing");
    }
    uid = creationUid;
    if (observedOwner().isEmpty()) {
      throw new IllegalStateException("created namespace is absent");
    }
  }

  private Optional<JsonNode> observedOwner() throws Exception {
    final var current = client.find("get", "namespace", name, "--ignore-not-found", "-o", "json");
    if (current.isEmpty()) {
      return Optional.empty();
    }
    final var metadata = current.orElseThrow().path("metadata");
    final var observedUid = metadata.path("uid");
    if (!observedUid.isTextual()
        || observedUid.asText().isBlank()
        || !name.equals(metadata.path("name").asText())
        || !runId.equals(metadata.path("labels").path(OwnedNamespace.OWNER_LABEL).asText())
        || (!uid.isEmpty() && !uid.equals(metadata.path("uid").asText()))) {
      throw new IllegalStateException(
          "The namespace owner label or UID differs from this run. "
              + "The tool cannot adopt the namespace.");
    }
    return Optional.of(metadata);
  }

  void cleanup() throws Exception {
    final var current = observedOwner();
    if (current.isPresent()) {
      final var version = current.orElseThrow().path("resourceVersion");
      if (uid.isBlank() || !version.isTextual() || version.asText().isBlank()) {
        throw new IllegalStateException(
            "Namespace cleanup requires original UID and resourceVersion");
      }
      final var options = Map.of("apiVersion", "v1", "kind", "DeleteOptions",
          "preconditions", Map.of("uid", uid, "resourceVersion", version.asText()));
      client.run(new ObjectMapper().writeValueAsString(options), "delete", "--raw",
          "/api/v1/namespaces/" + name, "-f", "-");
      if (observedOwner().isPresent()) {
        client.execute("", Duration.ofMinutes(3), "wait", "--for=delete",
            "namespace/" + name, "--timeout=120s").checked();
      }
      if (observedOwner().isPresent()) {
        throw new IllegalStateException("Run-owned namespace is still present");
      }
    }
  }

  boolean ownsCurrent() throws Exception {
    return !uid.isBlank() && observedOwner().isPresent();
  }

  String uid() {
    return uid;
  }
}
