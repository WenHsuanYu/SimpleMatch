package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Business fault injection uses the namespace UID returned by creation. */
class KubernetesNamespaceTest {
  @TempDir Path temporary;

  @Test
  void rejectedCreateDoesNotEstablishNamespaceIdentity() throws Exception {
    try (var api = new KubernetesApiFixture(temporary)) {
      final var target = new KubernetesNamespace(api.client(), "scenario", "run");
      assertThrows(IOException.class, target::create);
      assertEquals("", target.uid());
    }
  }

  @Test
  void creationResponseUidIsAuthoritativeEvenWhenLabelRemainsTheSame() throws Exception {
    try (var api = new KubernetesApiFixture(temporary)) {
      api.allowNamespaceCreate(namespace("scenario", "original", "run"));
      final var target = new KubernetesNamespace(api.client(), "scenario", "run");
      target.create();
      assertEquals("original", target.uid());
      assertEquals(
          "scenario", api.namespaceCreateRequest.get().path("metadata").path("name").asText());
      assertEquals(
          "run",
          api.namespaceCreateRequest
              .get()
              .path("metadata")
              .path("labels")
              .path(OwnedNamespace.OWNER_LABEL)
              .asText());
    }
  }

  @Test
  void rejectsReplacementBetweenCreateResponseAndFirstGet() throws Exception {
    try (var api = new KubernetesApiFixture(temporary)) {
      api.allowNamespaceCreate(
          namespace("scenario", "original", "run"), namespace("scenario", "replacement", "run"));
      final var target = new KubernetesNamespace(api.client(), "scenario", "run");
      assertThrows(IllegalStateException.class, target::create);
      assertEquals("original", target.uid());
    }
  }

  @Test
  void numericNamespaceUidFromCreateResponseIsNotAnIdentity() throws Exception {
    try (var api = new KubernetesApiFixture(temporary)) {
      final var response =
          (ObjectNode) api.json.valueToTree(namespace("scenario", "original", "run"));
      ((ObjectNode) response.path("metadata")).put("uid", 42);
      api.allowNamespaceCreate(response, namespace("scenario", "42", "run"));
      final var target = new KubernetesNamespace(api.client(), "scenario", "run");
      assertThrows(IllegalStateException.class, target::create);
      assertEquals("", target.uid(), "a numeric POST UID is not a resource identity");
    }
  }

  @Test
  void rejectsMissingNamespaceUid() throws Exception {
    try (var api = new KubernetesApiFixture(temporary)) {
      api.allowNamespaceCreate(namespace("scenario", "", "run"));
      final var target = new KubernetesNamespace(api.client(), "scenario", "run");
      assertThrows(IllegalStateException.class, target::create);
      assertEquals("", target.uid());
    }
  }

  private static Map<String, Object> namespace(String name, String uid, String owner) {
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
