package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Namespace deletion requires the UID returned by the original create operation. */
class KubernetesNamespaceTest {
  @TempDir Path temporary;

  @Test
  void rejectedCreateCannotAdoptSameLabelReplacementForDeletion() throws Exception {
    try (var api = new KubernetesApiFixture(temporary)) {
      api.put("/api/v1/namespaces/kube-system", namespace("kube-system", "cluster-uid", "run"));
      final var target = new KubernetesNamespace(api.client(), "scenario", "run", "cluster-uid");
      assertThrows(IOException.class, target::create);
      api.put("/api/v1/namespaces/scenario", namespace("scenario", "replacement", "run"));

      final var failure =
          assertThrows(
              IllegalStateException.class, () -> target.cleanup(temporary.resolve("evidence")));
      assertTrue(failure.getMessage().contains("creation UID"));
      assertTrue(api.deletions.isEmpty());
    }
  }

  @Test
  void creationResponseUidIsAuthoritativeEvenWhenLabelRemainsTheSame() throws Exception {
    try (var api = new KubernetesApiFixture(temporary)) {
      api.allowNamespaceCreate(namespace("scenario", "original", "run"));
      api.put("/api/v1/namespaces/kube-system", namespace("kube-system", "cluster-uid", "run"));
      final var target = new KubernetesNamespace(api.client(), "scenario", "run", "cluster-uid");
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
      api.put("/api/v1/namespaces/scenario", namespace("scenario", "replacement", "run"));

      assertThrows(
          IllegalStateException.class, () -> target.cleanup(temporary.resolve("evidence")));
      assertTrue(api.deletions.isEmpty());
    }
  }

  @Test
  void replacementBetweenCreateResponseAndFirstGetCannotBecomeCleanupAuthority() throws Exception {
    try (var api = new KubernetesApiFixture(temporary)) {
      api.allowNamespaceCreate(
          namespace("scenario", "original", "run"), namespace("scenario", "replacement", "run"));
      api.put("/api/v1/namespaces/kube-system", namespace("kube-system", "cluster-uid", "run"));
      final var target = new KubernetesNamespace(api.client(), "scenario", "run", "cluster-uid");
      assertThrows(IllegalStateException.class, target::create);
      assertEquals("original", target.uid());
      assertThrows(
          IllegalStateException.class, () -> target.cleanup(temporary.resolve("evidence")));
      assertTrue(api.deletions.isEmpty());
    }
  }

  @Test
  void numericNamespaceUidFromCreateResponseIsNotAnIdentity() throws Exception {
    try (var api = new KubernetesApiFixture(temporary)) {
      final var response =
          (ObjectNode) api.json.valueToTree(namespace("scenario", "original", "run"));
      ((ObjectNode) response.path("metadata")).put("uid", 42);
      api.allowNamespaceCreate(response, namespace("scenario", "42", "run"));
      final var target = new KubernetesNamespace(api.client(), "scenario", "run", "cluster-uid");
      assertThrows(IllegalStateException.class, target::create);
      assertEquals("", target.uid(), "a numeric POST UID must not become cleanup authority");
    }
  }

  @Test
  void unidentifiableCreateResponseCannotAuthorizeNamespaceDeletion() throws Exception {
    try (var api = new KubernetesApiFixture(temporary)) {
      api.allowNamespaceCreate(namespace("scenario", "", "run"));
      api.put("/api/v1/namespaces/kube-system", namespace("kube-system", "cluster-uid", "run"));
      final var target = new KubernetesNamespace(api.client(), "scenario", "run", "cluster-uid");
      assertThrows(IllegalStateException.class, target::create);
      assertThrows(
          IllegalStateException.class, () -> target.cleanup(temporary.resolve("evidence")));
      assertTrue(api.deletions.isEmpty());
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
