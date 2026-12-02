package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.junit.jupiter.api.Test;

/** Verifies that invalid OCI attachment configs report the actual rejected property. */
class KubernetesImageAttachmentDiagnosticTest {
  @Test
  void rejectsNonObjectAttachmentConfigWithoutClaimingItIsNonempty() {
    final var json = JsonNodeFactory.instance;
    assertDoesNotThrow(() -> KubernetesImageAttachment.requireEmptyConfig(json.objectNode()));

    for (var nonObject : java.util.List.of(json.nullNode(), json.textNode(""), json.arrayNode())) {
      final var failure = assertThrows(IllegalStateException.class,
          () -> KubernetesImageAttachment.requireEmptyConfig(nonObject));
      assertTrue(failure.getMessage().contains("not an object"), failure.getMessage());
    }
  }

  @Test
  void rejectsNonemptyObjectAttachmentConfigWithoutCallingItNonObject() {
    final var config = JsonNodeFactory.instance.objectNode().put("type", "artifact");
    final var failure = assertThrows(IllegalStateException.class,
        () -> KubernetesImageAttachment.requireEmptyConfig(config));
    assertTrue(failure.getMessage().contains("nonempty"), failure.getMessage());
  }
}
