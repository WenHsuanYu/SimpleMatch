package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.UUID;

/** Verifies distinct Gateway audit and Kafka source contracts during Unified isolation. */
final class UnifiedMarketDataIsolationAssertions {
  private UnifiedMarketDataIsolationAssertions() {}

  /** Requires one automatic Gateway pause while preserving the earlier audit history. */
  static void requireSingleCriticalPause(JsonNode before, JsonNode after) {
    assertTrue(before.isArray() && after.isArray(), "Both Gateway audit values must be arrays");
    assertEquals(before.size() + 1, after.size(),
        "A critical consumer outage must add exactly one Gateway PAUSE_NEW_ORDERS audit record");
    for (int index = 0; index < before.size(); index++) {
      assertEquals(before.get(index), after.get(index),
          "A critical consumer outage must not change earlier Gateway audit records");
    }
    final var pause = after.get(before.size());
    assertFalse(pause.path("id").asText().isBlank(), "The Gateway pause must have an audit ID");
    assertEquals("PAUSE_NEW_ORDERS", pause.path("operation").asText());
    assertEquals("ACCEPTED", pause.path("outcome").asText());
    assertEquals("NEW_ORDERS_PAUSED", pause.path("gateState").asText());
    assertEquals("system", pause.path("actor").asText(),
        "The Gateway must record the system as the actor for an automatic critical pause");
    assertEquals("PAUSE_REQUIRED", pause.path("readiness").asText());
  }

  /** Requires the Risk connector to hold all Matching commands before the fault. */
  static void requireCommandsHeld(JsonNode before, JsonNode after) {
    assertTrue(before.path("matchingCommands").path("partitions").isArray());
    assertEquals(before.path("matchingCommands"), after.path("matchingCommands"),
        "The matchingCommands Kafka observation must not change "
            + "while the Risk connector is PAUSED");
  }

  /** Requires an operator action before new orders can be accepted again. */
  static void requireGatePaused(JsonNode status) {
    assertEquals("NEW_ORDERS_PAUSED", status.path("gateState").asText(),
        "The Gateway gateState must equal NEW_ORDERS_PAUSED at this observation");
  }

  /** Recovers eligibility, but never treats it as authority to reopen the Gateway. */
  static void requireRecoveredReadiness(JsonNode status) {
    requireGatePaused(status);
    final JsonNode system = status.path("tradingSystemStatus");
    assertEquals("OPEN_ELIGIBLE", system.path("readiness").asText(),
        "Critical readiness must recover independently of the operator-controlled Gateway gate");
    assertTrue(system.path("openEligible").asBoolean(false),
        "The recovered critical system must be eligible before the operator can reopen");
  }

  /** Proves an actual second external FIX NewOrderSingle was rejected during the pause. */
  static void requirePausedFixRejection(JsonNode reply, String originalClOrdId, UUID account) {
    assertEquals("SUBMIT", reply.path("phase").asText());
    assertEquals("REJ-" + originalClOrdId, reply.path("clOrdId").asText());
    assertEquals(account.toString(), reply.path("accountId").asText());
    assertEquals("8", reply.path("execType").asText());
    assertEquals("8", reply.path("ordStatus").asText());
    assertEquals("3", reply.path("timeInForce").asText());
    assertFalse(reply.path("execId").asText().isBlank(),
        "Rejected FIX ExecutionReport must carry a physical ExecID");
    assertTrue(reply.path("msgSeqNum").asInt(0) > 0,
        "Rejected FIX ExecutionReport must carry a positive wire message sequence");
  }
}
