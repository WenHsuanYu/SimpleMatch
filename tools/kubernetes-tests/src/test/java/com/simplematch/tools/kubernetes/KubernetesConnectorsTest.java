package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.List;
import java.util.Map;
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

  private static JsonNode status(String connectorState, List<String> tasks) {
    return JSON.valueToTree(
        Map.of(
            "connector",
            Map.of("state", connectorState),
            "tasks",
            tasks.stream().map(state -> Map.of("state", state)).toList()));
  }
}
