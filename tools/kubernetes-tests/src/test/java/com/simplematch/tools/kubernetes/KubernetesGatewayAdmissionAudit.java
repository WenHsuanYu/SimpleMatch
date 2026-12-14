package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Map;

/** Rejects unexpected Gateway operational transitions during a monitored fault. */
final class KubernetesGatewayAdmissionAudit {
  private final KubernetesPostgres postgres;
  private final ObjectMapper json = new ObjectMapper();
  private final JsonNode baseline;

  KubernetesGatewayAdmissionAudit(KubernetesPostgres postgres) throws Exception {
    this.postgres = postgres;
    baseline = snapshot();
  }

  JsonNode baseline() {
    return baseline;
  }

  static void requireUnchanged(JsonNode before, JsonNode after) {
    assertTrue(before.isArray() && after.isArray(), "Both Gateway audit values must be arrays");
    assertEquals(before, after, "Gateway operational audit changed during the monitored fault");
  }

  /** Load may trigger the existing Matching safety pause, but only an operator can reopen it. */
  static void requireLoadTransitions(JsonNode before, JsonNode after) {
    requireLoadTransitions(before, after, false);
  }

  private static void requireLoadTransitions(JsonNode before, JsonNode after,
      boolean allowPendingPause) {
    assertTrue(before.isArray() && after.isArray() && after.size() >= before.size(),
        "Gateway audit must preserve every baseline operation");
    for (int index = 0; index < before.size(); index++) {
      assertEquals(before.get(index), after.get(index),
          "Gateway audit history must preserve its original prefix");
    }
    boolean paused = false;
    for (int index = before.size(); index < after.size(); index++) {
      final JsonNode operation = after.get(index);
      if ("PAUSE_NEW_ORDERS".equals(operation.path("operation").asText())) {
        assertTrue(!paused, "Repeated Gateway pause without explicit operator reopen");
        assertEquals("ACCEPTED", operation.path("outcome").asText());
        assertEquals("NEW_ORDERS_PAUSED", operation.path("gateState").asText());
        assertEquals("system", operation.path("actor").asText());
        assertEquals("PAUSE_REQUIRED", operation.path("readiness").asText());
        assertTrue(operation.path("reason").asText().matches(
            "MATCHING_PARTITION_[0-4]_LAGGING"),
            "Bounded workload may only recover after a Matching lag pause");
        paused = true;
      } else {
        assertEquals("OPEN", operation.path("operation").asText());
        assertTrue(paused, "Unexpected Gateway OPEN without a preceding load pause");
        assertEquals("gradle-certification", operation.path("actor").asText());
        assertEquals("OPEN_ELIGIBLE", operation.path("readiness").asText());
        if ("REJECTED".equals(operation.path("outcome").asText())) {
          assertEquals("NEW_ORDERS_PAUSED", operation.path("gateState").asText(),
              "Failed operator qualification must not reopen admission");
          continue;
        }
        assertEquals("ACCEPTED", operation.path("outcome").asText());
        assertEquals("OPEN", operation.path("gateState").asText());
        paused = false;
      }
    }
    assertTrue(allowPendingPause || !paused,
        "Gateway must finish the bounded workload explicitly OPEN");
  }

  /** Validates all transitions before issuing an explicit operator recovery. */
  static void requireAllowedInterwaveTransitions(JsonNode before, JsonNode after) {
    requireLoadTransitions(before, after, true);
  }

  JsonNode snapshot() throws Exception {
    return json.readTree(
        postgres.execute(
            """
            SELECT COALESCE(json_agg(json_build_object(
              'id', audit_id, 'operation', operation, 'outcome', outcome,
              'gateState', gate_state, 'actor', actor, 'readiness', readiness,
              'reason', reason,
              'recordedAt', recorded_at_unix_ms)
              ORDER BY recorded_at_unix_ms, audit_id), '[]'::json)::text
            FROM quickfix_gateway.gateway_operation_audit;
            """,
            Map.of()));
  }
}
