package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Set;
import org.junit.jupiter.api.Test;

class KubernetesMarketDataWriterFenceTest {
  @Test
  void validatedNodeIdentityMustBeImmutableDockerIdNotReusableName() throws Exception {
    final var inspected =
        new ObjectMapper()
            .readTree(
                """
                [{"Id":"a932","Name":"/simplematch-disposable-worker","State":{"Running":true}}]
                """);
    assertEquals("a932", KubernetesMarketDataWriterFence.verifiedNodeId(inspected, Set.of("a932")));
    assertThrows(
        AssertionError.class,
        () -> KubernetesMarketDataWriterFence.verifiedNodeId(inspected, Set.of("canonical-node")));
  }

  @Test
  void execMustUseVerifiedDockerIdRatherThanMutableNodeName() {
    final var command =
        KubernetesMarketDataWriterFence.nodeExecArguments(
            "a932", Set.of("a932"), "crictl", "ps", "-o", "json");
    assertArrayEquals(new String[] {"exec", "a932", "crictl", "ps", "-o", "json"}, command);
    assertThrows(
        AssertionError.class,
        () ->
            KubernetesMarketDataWriterFence.nodeExecArguments(
                "simplematch-disposable-worker", Set.of("a932"), "crictl", "ps"));
  }
}
