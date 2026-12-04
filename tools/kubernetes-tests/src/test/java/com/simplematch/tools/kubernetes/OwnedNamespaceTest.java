package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class OwnedNamespaceTest {
  @TempDir Path temporary;

  @Test
  void deletionUsesUidAndVersionAndRefusesReplacedNamespace() throws Exception {
    try (var api = new KubernetesApiFixture(temporary)) {
      api.put("/api/v1/namespaces/scenario", namespace("scenario", "original", "run"));
      final var client = api.client();
      final var target = new OwnedNamespace(client, "scenario", "original", "run");
      target.requestDeletion();
      final var preconditions = api.deletions.get(0).path("preconditions");
      assertEquals("original", preconditions.path("uid").asText());
      assertEquals("42", preconditions.path("resourceVersion").asText());
      target.requestDeletion();
      assertEquals(1, api.deletions.size());
      api.put("/api/v1/namespaces/scenario", namespace("scenario", "replacement", "run"));
      assertThrows(IllegalStateException.class, target::requestDeletion);
      assertEquals(1, api.deletions.size());
    }
  }

  @Test
  void absentResourcesHaveOneOptionalRepresentationAndCannotSatisfyRequiredReads()
      throws Exception {
    try (var api = new KubernetesApiFixture(temporary)) {
      final var client = api.client();
      for (String kind : List.of("namespace", "storageclass")) {
        assertTrue(
            client.find("get", kind, "missing", "--ignore-not-found", "-o", "json").isEmpty());
        assertThrows(
            IOException.class,
            () -> client.read("get", kind, "missing", "--ignore-not-found", "-o", "json"));
      }
      new OwnedNamespace(client, "missing", "expected-uid", "run").requestDeletion();
      assertTrue(api.deletions.isEmpty());
    }
  }

  @Test
  void deletionRejectsMissingOrNontextualApiResourceVersion() throws Exception {
    try (var api = new KubernetesApiFixture(temporary)) {
      final var target = new OwnedNamespace(api.client(), "scenario", "original", "run");
      for (int variant = 0; variant < 3; variant++) {
        final var document =
            (ObjectNode) api.json.valueToTree(namespace("scenario", "original", "run"));
        final var metadata = (ObjectNode) document.path("metadata");
        switch (variant) {
          case 0 -> metadata.remove("resourceVersion");
          case 1 -> metadata.put("resourceVersion", "");
          case 2 -> metadata.put("resourceVersion", 42);
          default -> throw new AssertionError("unreachable version variant");
        }
        api.put("/api/v1/namespaces/scenario", document);
        assertThrows(IllegalStateException.class, target::requestDeletion);
        assertTrue(api.deletions.isEmpty());
      }
    }
  }

  private Map<String, Object> namespace(String name, String uid, String owner) {
    return Map.of(
        "apiVersion",
        "v1",
        "kind",
        "Namespace",
        "metadata",
        Map.of(
            "name",
            name,
            "uid",
            uid,
            "resourceVersion",
            "42",
            "labels",
            Map.of(OwnedNamespace.OWNER_LABEL, owner)));
  }
}
