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
    final var pause = requireSingleAppend(before, after);
    assertEquals("PAUSE_NEW_ORDERS", pause.path("operation").asText());
    assertEquals("NEW_ORDERS_PAUSED", pause.path("gateState").asText());
    assertEquals("system", pause.path("actor").asText(),
        "The Gateway must record the system as the actor for an automatic critical pause");
    assertEquals("PAUSE_REQUIRED", pause.path("readiness").asText());
  }

  /** Requires the explicit operator action following the critical pause. */
  static void requireOperatorReopen(JsonNode paused, JsonNode after) {
    requirePreservedPrefix(paused, after);
    assertTrue(after.size() > paused.size(), "The operator must reopen the Gateway");
    for (int index = paused.size(); index < after.size() - 1; index++) {
      final var retry = after.get(index);
      requireOperatorOpen(retry);
      assertEquals("REJECTED", retry.path("outcome").asText());
      assertEquals("NEW_ORDERS_PAUSED", retry.path("gateState").asText());
    }
    final var reopen = after.get(after.size() - 1);
    requireOperatorOpen(reopen);
    assertEquals("ACCEPTED", reopen.path("outcome").asText());
    assertEquals("OPEN", reopen.path("gateState").asText());
    assertEquals("OPEN_ELIGIBLE", reopen.path("readiness").asText());
  }

  private static void requireOperatorOpen(JsonNode reopen) {
    assertFalse(reopen.path("id").asText().isBlank(), "The operation must have an audit ID");
    assertEquals("OPEN", reopen.path("operation").asText());
    assertEquals("gradle-certification", reopen.path("actor").asText());
  }

  private static JsonNode requireSingleAppend(JsonNode before, JsonNode after) {
    requirePreservedPrefix(before, after);
    assertEquals(before.size() + 1, after.size(),
        "The operation must append exactly one Gateway audit record");
    final var operation = after.get(before.size());
    assertFalse(operation.path("id").asText().isBlank(), "The operation must have an audit ID");
    assertEquals("ACCEPTED", operation.path("outcome").asText());
    return operation;
  }

  private static void requirePreservedPrefix(JsonNode before, JsonNode after) {
    assertTrue(before.isArray() && after.isArray(), "Both Gateway audit values must be arrays");
    assertTrue(after.size() >= before.size(), "Earlier Gateway audit records must remain present");
    for (int index = 0; index < before.size(); index++) {
      assertEquals(before.get(index), after.get(index),
          "Earlier Gateway audit records must remain unchanged");
    }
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
