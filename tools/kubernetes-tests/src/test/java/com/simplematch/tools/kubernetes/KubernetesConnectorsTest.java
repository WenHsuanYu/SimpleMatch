package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** Connector convergence requires the owner and every nonempty task to agree. */
class KubernetesConnectorsTest {
  private static final ObjectMapper JSON = new ObjectMapper();

  @Test
  void readinessRequiresEveryTaskAndTheConnectorToReachTheRequestedState() {
    for (String requested : List.of("PAUSED", "RUNNING")) {
      assertTrue(
          KubernetesConnectors.hasConverged(
              status(requested, List.of(requested)), requested, false));
      assertTrue(
          KubernetesConnectors.hasConverged(
              status(requested, List.of(requested, requested)), requested, false));
      assertFalse(
          KubernetesConnectors.hasConverged(status(requested, List.of()), requested, false));
      assertFalse(
          KubernetesConnectors.hasConverged(
              status(requested, List.of("FAILED")), requested, false));
      assertFalse(
          KubernetesConnectors.hasConverged(
              status("FAILED", List.of(requested)), requested, false));
      assertFalse(
          KubernetesConnectors.hasConverged(
              status(requested, List.of(requested, "FAILED")), requested, false));
      assertFalse(
          KubernetesConnectors.hasConverged(
              JSON.valueToTree(Map.of("tasks", List.of())), requested, false));
    }
  }

  @Test
  void singleTaskConstraintIsNotSilentlyIgnored() {
    assertTrue(
        KubernetesConnectors.hasConverged(status("RUNNING", List.of("RUNNING")), "RUNNING", true));
    assertFalse(
        KubernetesConnectors.hasConverged(
            status("RUNNING", List.of("RUNNING", "RUNNING")), "RUNNING", true));
    assertFalse(
        KubernetesConnectors.hasConverged(
            JSON.valueToTree(
                Map.of(
                    "connector",
                    Map.of("state", "RUNNING"),
                    "tasks",
                    Map.of("0", Map.of("state", "RUNNING")))),
            "RUNNING",
            false));
  }

  @Test
  void uncertainPostIsReconciledWithoutSubmittingTheConnectorTwice() throws Exception {
    final var posts = new AtomicInteger();
    final var expected = JSON.valueToTree(Map.of("connector.class", "owner.Source"));
    KubernetesConnectors.registerAndObserve("owner-outbox", "{}", expected, false,
        Duration.ofSeconds(2), (method, path, body, budget) -> {
          if ("POST".equals(method)) {
            posts.incrementAndGet();
            return KubernetesConnectors.checkedPostResult(
                new BoundedCommand.Result(28, "", "curl timed out", false));
          }
          return switch (path) {
            case "/connectors" -> "[\"owner-outbox\"]";
            case "/connectors/owner-outbox/config" ->
                "{\"connector.class\":\"owner.Source\"}";
            case "/connectors/owner-outbox/status" ->
                "{\"connector\":{\"state\":\"RUNNING\"},"
                    + "\"tasks\":[{\"state\":\"RUNNING\"}]}";
            default -> throw new IllegalArgumentException(path);
          };
        });
    assertEquals(1, posts.get());
  }

  @Test
  void uncertainPostRejectsDifferentCommittedConnectorConfiguration() {
    final var posts = new AtomicInteger();
    final var expected = JSON.valueToTree(Map.of("connector.class", "owner.Source"));
    final var failure = assertThrows(IllegalStateException.class,
        () -> KubernetesConnectors.registerAndObserve("owner-outbox", "{}", expected, false,
            Duration.ofSeconds(2), (method, path, body, budget) -> {
              if ("POST".equals(method)) {
                posts.incrementAndGet();
                throw new TimeoutException("POST response lost");
              }
              return switch (path) {
                case "/connectors" -> "[\"owner-outbox\"]";
                case "/connectors/owner-outbox/config" ->
                    "{\"connector.class\":\"different.Source\"}";
                default -> throw new IllegalArgumentException(path);
              };
            }));
    assertEquals(1, posts.get());
    assertEquals("existing connector configuration differs: connector.class", failure.getMessage());
    assertEquals(1, failure.getSuppressed().length);
    assertTrue(failure.getSuppressed()[0] instanceof TimeoutException);
  }

  @Test
  void curlTimeoutExitIsUncertainButOtherCommandFailuresAreNot() throws Exception {
    assertThrows(TimeoutException.class,
        () -> KubernetesConnectors.checkedPostResult(
            new BoundedCommand.Result(28, "", "curl: (28) Operation timed out", false)));
    assertThrows(java.io.IOException.class,
        () -> KubernetesConnectors.checkedPostResult(
            new BoundedCommand.Result(7, "", "curl: (7) Connection refused", false)));
    assertThrows(java.io.IOException.class,
        () -> KubernetesConnectors.checkedPostResult(
            new BoundedCommand.Result(28, "", "truncated", true)));
  }

  private static JsonNode status(String connectorState, List<String> tasks) {
    return JSON.valueToTree(
        Map.of(
            "connector",
            Map.of("state", connectorState),
            "tasks",
            tasks.stream().map(state -> Map.of("state", state)).toList()));
  }
}
