package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Map;

/** Deletes only the originally observed namespace under atomic API preconditions. */
record OwnedNamespace(KubernetesClient client, String name, String uid, String runId) {
  static final String OWNER_LABEL = "simplematch.io/verification-run";

  void requestDeletion() throws Exception {
    final var current = client.find("get", "namespace", name, "--ignore-not-found", "-o", "json");
    if (current.isEmpty()) {
      return;
    }
    final var metadata = current.orElseThrow().path("metadata");
    final var observedUid = metadata.path("uid");
    final var version = metadata.path("resourceVersion");
    if (!observedUid.isTextual()
        || !uid.equals(observedUid.asText())
        || !name.equals(metadata.path("name").asText())
        || !runId.equals(metadata.path("labels").path(OWNER_LABEL).asText())
        || !version.isTextual()
        || version.asText().isBlank()) {
      throw new IllegalStateException(
          "Namespace identity, owner label or resource version cannot authorize deletion.");
    }
    final var options =
        Map.of(
            "apiVersion",
            "v1",
            "kind",
            "DeleteOptions",
            "propagationPolicy",
            "Foreground",
            "preconditions",
            Map.of("uid", uid, "resourceVersion", version.asText()));
    client.run(
        new ObjectMapper().writeValueAsString(options),
        "delete",
        "--raw",
        "/api/v1/namespaces/" + name,
        "-f",
        "-");
  }
}
