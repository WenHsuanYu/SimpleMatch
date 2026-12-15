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
    assertEquals(before, after, "Gateway operational audit changed during uninterrupted admission");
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
