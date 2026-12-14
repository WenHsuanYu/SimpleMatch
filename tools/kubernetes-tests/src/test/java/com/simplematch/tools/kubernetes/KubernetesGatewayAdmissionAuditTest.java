package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import org.junit.jupiter.api.Test;

/** Validates the exact operational trail permitted during bounded real FIX load. */
class KubernetesGatewayAdmissionAuditTest {
  private final ObjectMapper json = new ObjectMapper();

  @Test
  void boundedLoadRejectsAnyPauseOrOperatorReopenEvenWhenRecovered() throws Exception {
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
    assertDoesNotThrow(() -> KubernetesGatewayAdmissionAudit.requireUnchanged(baseline, baseline));
    assertThrows(AssertionError.class,
        () -> KubernetesGatewayAdmissionAudit.requireUnchanged(baseline, resumed));
    final var paused = resumed.deepCopy();
    ((ArrayNode) paused).remove(2);
    assertThrows(AssertionError.class,
        () -> KubernetesGatewayAdmissionAudit.requireUnchanged(baseline, paused));
    final var replaced = baseline.deepCopy();
    ((ArrayNode) replaced).set(0, resumed.get(2));
    assertThrows(AssertionError.class,
        () -> KubernetesGatewayAdmissionAudit.requireUnchanged(baseline, replaced));
  }
}
