package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** Validates the exact operational trail permitted during bounded real FIX load. */
class KubernetesGatewayAdmissionAuditTest {
  private final ObjectMapper json = new ObjectMapper();

  @Test
  void boundedLoadAllowsOnlyMatchingLagPauseAndExplicitOperatorRecovery() throws Exception {
    final JsonNode baseline = json.readTree(
        """
        [{"id":"open","operation":"OPEN","outcome":"ACCEPTED","gateState":"OPEN",
          "actor":"gradle-certification","readiness":"OPEN_ELIGIBLE"}]
        """);
    final JsonNode resumed = json.readTree(
        """
        [{"id":"open","operation":"OPEN","outcome":"ACCEPTED","gateState":"OPEN",
          "actor":"gradle-certification","readiness":"OPEN_ELIGIBLE"},
         {"id":"pause","operation":"PAUSE_NEW_ORDERS","outcome":"ACCEPTED",
          "gateState":"NEW_ORDERS_PAUSED","actor":"system",
          "readiness":"PAUSE_REQUIRED","reason":"MATCHING_PARTITION_0_LAGGING"},
         {"id":"reopen","operation":"OPEN","outcome":"ACCEPTED",
          "gateState":"OPEN","actor":"gradle-certification",
          "readiness":"OPEN_ELIGIBLE"}]
        """);
    assertDoesNotThrow(() -> KubernetesGatewayAdmissionAudit.requireLoadTransitions(
        baseline, resumed));
    assertDoesNotThrow(() -> KubernetesGatewayAdmissionAudit.requireLoadTransitions(
        baseline, baseline));
    final var withRejectedOperatorAttempt = resumed.deepCopy();
    ((ArrayNode) withRejectedOperatorAttempt).insert(2, json.readTree(
        """
        {"id":"early","operation":"OPEN","outcome":"REJECTED",
         "gateState":"NEW_ORDERS_PAUSED","actor":"gradle-certification",
         "readiness":"OPEN_ELIGIBLE"}
        """));
    assertDoesNotThrow(() -> KubernetesGatewayAdmissionAudit.requireLoadTransitions(
        baseline, withRejectedOperatorAttempt));
    final var paused = resumed.deepCopy();
    ((ArrayNode) paused).remove(2);
    assertDoesNotThrow(() -> KubernetesGatewayAdmissionAudit.requireAllowedInterwaveTransitions(
        baseline, paused));
    assertThrows(AssertionError.class,
        () -> KubernetesGatewayAdmissionAudit.requireLoadTransitions(baseline, paused));
    for (var field : Map.of("operation", "INTERRUPT_MARKET",
        "actor", "unknown", "readiness", "INTERRUPT_REQUIRED",
        "reason", "CRITICAL_CONSUMER_ACCOUNT_QUARANTINED").entrySet()) {
      final var invalid = resumed.deepCopy();
      ((ObjectNode) invalid.get(1)).put(field.getKey(), field.getValue());
      assertThrows(AssertionError.class,
          () -> KubernetesGatewayAdmissionAudit.requireLoadTransitions(baseline, invalid),
          field.getKey());
      assertThrows(AssertionError.class,
          () -> KubernetesGatewayAdmissionAudit.requireAllowedInterwaveTransitions(
              baseline, invalid), field.getKey());
    }
  }
}
