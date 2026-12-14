package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** Critical-Pod fencing must be distinguishable from optional Unified isolation. */
class UnifiedMarketDataIsolationAuditTest {
  private final ObjectMapper json = new ObjectMapper();

  @Test
  void allowsExactlyOneDurableCriticalPauseAfterTheUnchangedOptionalPhase() throws Exception {
    final JsonNode baseline = json.readTree(
        """
        [{"id":"open","operation":"OPEN","outcome":"ACCEPTED","gateState":"OPEN",
          "actor":"verification","readiness":"OPEN_ELIGIBLE"}]
        """);
    final JsonNode critical = json.readTree(
        """
        [{"id":"open","operation":"OPEN","outcome":"ACCEPTED","gateState":"OPEN",
          "actor":"verification","readiness":"OPEN_ELIGIBLE"},
         {"id":"pause","operation":"PAUSE_NEW_ORDERS","outcome":"ACCEPTED",
          "gateState":"NEW_ORDERS_PAUSED","actor":"system","readiness":"PAUSE_REQUIRED"}]
        """);
    KubernetesGatewayAdmissionAudit.requireUnchanged(baseline, baseline);
    UnifiedMarketDataIsolationAssertions.requireSingleCriticalPause(baseline, critical);
    assertThrows(AssertionError.class, () ->
        KubernetesGatewayAdmissionAudit.requireUnchanged(baseline, critical));
    final var reopened = (ArrayNode) critical.deepCopy();
    reopened.addObject().put("id", "retry").put("operation", "OPEN")
        .put("outcome", "REJECTED").put("gateState", "NEW_ORDERS_PAUSED")
        .put("actor", "gradle-certification").put("readiness", "OPEN_ELIGIBLE");
    reopened.addObject().put("id", "reopen").put("operation", "OPEN")
        .put("outcome", "ACCEPTED").put("gateState", "OPEN")
        .put("actor", "gradle-certification").put("readiness", "OPEN_ELIGIBLE");
    UnifiedMarketDataIsolationAssertions.requireOperatorReopen(critical, reopened);
    final var duplicateAcceptance = reopened.deepCopy();
    ((ObjectNode) duplicateAcceptance.get(critical.size()))
        .put("outcome", "ACCEPTED").put("gateState", "OPEN");
    assertThrows(AssertionError.class, () ->
        UnifiedMarketDataIsolationAssertions.requireOperatorReopen(critical, duplicateAcceptance));
    final var unsafeRetry = reopened.deepCopy();
    ((ObjectNode) unsafeRetry.get(critical.size())).put("gateState", "OPEN");
    assertThrows(AssertionError.class, () ->
        UnifiedMarketDataIsolationAssertions.requireOperatorReopen(critical, unsafeRetry));
    ((ObjectNode) reopened.get(reopened.size() - 1)).put("actor", "system");
    assertThrows(AssertionError.class,
        () -> UnifiedMarketDataIsolationAssertions.requireOperatorReopen(critical, reopened));
  }

  @Test
  void rejectsMissingExtraOrUnexpectedCriticalTransitions() throws Exception {
    final JsonNode baseline = json.readTree(
        """
        [{"id":"open","operation":"OPEN","outcome":"ACCEPTED","gateState":"OPEN",
          "actor":"verification","readiness":"OPEN_ELIGIBLE"}]
        """);
    final JsonNode noPause = baseline;
    final JsonNode wrongPause = json.readTree(
        """
        [{"id":"open","operation":"OPEN","outcome":"ACCEPTED","gateState":"OPEN",
          "actor":"verification","readiness":"OPEN_ELIGIBLE"},
         {"id":"pause","operation":"OPEN","outcome":"ACCEPTED","gateState":"OPEN",
          "actor":"system","readiness":"PAUSE_REQUIRED"}]
        """);
    final JsonNode extra = json.readTree(
        """
        [{"id":"open","operation":"OPEN","outcome":"ACCEPTED","gateState":"OPEN",
          "actor":"verification","readiness":"OPEN_ELIGIBLE"},
         {"id":"pause","operation":"PAUSE_NEW_ORDERS","outcome":"ACCEPTED",
          "gateState":"NEW_ORDERS_PAUSED","actor":"system","readiness":"PAUSE_REQUIRED"},
         {"id":"reopen","operation":"OPEN","outcome":"ACCEPTED","gateState":"OPEN"}]
        """);
    final JsonNode badPrefix = json.readTree(
        """
        [{"id":"replacement","operation":"OPEN","outcome":"ACCEPTED","gateState":"OPEN",
          "actor":"verification","readiness":"OPEN_ELIGIBLE"},
         {"id":"pause","operation":"PAUSE_NEW_ORDERS","outcome":"ACCEPTED",
          "gateState":"NEW_ORDERS_PAUSED","actor":"system","readiness":"PAUSE_REQUIRED"}]
        """);
    for (JsonNode invalid : java.util.List.of(noPause, wrongPause, extra, badPrefix)) {
      assertThrows(AssertionError.class,
          () -> UnifiedMarketDataIsolationAssertions.requireSingleCriticalPause(
              baseline, invalid));
    }
    final JsonNode correct = json.readTree(
        """
        [{"id":"open","operation":"OPEN","outcome":"ACCEPTED","gateState":"OPEN",
          "actor":"verification","readiness":"OPEN_ELIGIBLE"},
         {"id":"pause","operation":"PAUSE_NEW_ORDERS","outcome":"ACCEPTED",
          "gateState":"NEW_ORDERS_PAUSED","actor":"system","readiness":"PAUSE_REQUIRED"}]
        """);
    for (var field : java.util.Map.of("id", "", "outcome", "REJECTED",
        "gateState", "OPEN", "actor", "operator", "readiness", "OPEN_ELIGIBLE")
        .entrySet()) {
      final var invalid = correct.deepCopy();
      ((ObjectNode) invalid.get(1))
          .put(field.getKey(), field.getValue());
      assertThrows(AssertionError.class,
          () -> UnifiedMarketDataIsolationAssertions.requireSingleCriticalPause(
              baseline, invalid));
    }
  }

  @Test
  void permitsOpenEligibleReadinessWhileTheRecoveredCriticalConsumerKeepsTradingPaused()
      throws Exception {
    final JsonNode recovered = json.readTree(
        """
        {"gateState":"NEW_ORDERS_PAUSED",
         "tradingSystemStatus":{"readiness":"OPEN_ELIGIBLE","openEligible":true}}
        """);
    assertDoesNotThrow(() ->
        UnifiedMarketDataIsolationAssertions.requireRecoveredReadiness(recovered));
  }

  @Test
  void rejectsUnrecoveredCriticalReadinessOrAutomaticReopenAfterPersistenceRestart()
      throws Exception {
    final var notReady = json.readTree(
        """
        {"gateState":"NEW_ORDERS_PAUSED",
         "tradingSystemStatus":{"readiness":"PAUSE_REQUIRED","openEligible":false}}
        """);
    final var contradictory = json.readTree(
        """
        {"gateState":"NEW_ORDERS_PAUSED",
         "tradingSystemStatus":{"readiness":"OPEN_ELIGIBLE","openEligible":false}}
        """);
    final var reopened = json.readTree(
        """
        {"gateState":"OPEN",
         "tradingSystemStatus":{"readiness":"OPEN_ELIGIBLE","openEligible":true}}
        """);
    for (JsonNode invalid : java.util.List.of(notReady, contradictory, reopened)) {
      assertThrows(AssertionError.class, () ->
          UnifiedMarketDataIsolationAssertions.requireRecoveredReadiness(invalid));
    }
  }

  @Test
  void rejectsAnOpenGateDuringTheCriticalConsumerFaultOrAfterRecovery() throws Exception {
    final JsonNode reopened = json.readTree(
        """
        {"gateState":"OPEN","tradingSystemStatus":{"openEligible":true}}
        """);
    assertThrows(AssertionError.class,
        () -> UnifiedMarketDataIsolationAssertions.requireGatePaused(reopened));
  }

  @Test
  void requiresTheRiskConnectorToHoldTheExactKafkaCommandLog() throws Exception {
    final JsonNode before = json.readTree(
        """
        {"matchingCommands":{"partitions":[{"partition":0,"offset":7},
          {"partition":1,"offset":9}]}}
        """);
    final JsonNode changed = json.readTree(
        """
        {"matchingCommands":{"partitions":[{"partition":0,"offset":7},
          {"partition":1,"offset":10}]}}
        """);
    assertDoesNotThrow(() ->
        UnifiedMarketDataIsolationAssertions.requireCommandsHeld(before, before));
    assertThrows(AssertionError.class, () ->
        UnifiedMarketDataIsolationAssertions.requireCommandsHeld(before, changed));
  }

  @Test
  void acceptsOnlyRealCorrelatedFixRejectEvidenceDuringTheCriticalPause() throws Exception {
    final UUID account = UUID.fromString("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa");
    final var rejected = (ObjectNode) json.readTree(
        """
        {"phase":"SUBMIT","clOrdId":"REJ-UMD270-CRITICAL","accountId":
          "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa","execType":"8","ordStatus":"8",
          "timeInForce":"3","execId":"fix-reject-1","msgSeqNum":8}
        """);
    assertDoesNotThrow(() -> UnifiedMarketDataIsolationAssertions.requirePausedFixRejection(
        rejected, "UMD270-CRITICAL", account));
    for (var field : java.util.Map.of("phase", "REPLAY", "clOrdId", "UMD270-CRITICAL",
        "accountId", "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb", "execType", "0",
        "ordStatus", "0", "timeInForce", "0", "execId", "").entrySet()) {
      final var changed = rejected.deepCopy();
      changed.put(field.getKey(), field.getValue());
      assertThrows(AssertionError.class, () ->
          UnifiedMarketDataIsolationAssertions.requirePausedFixRejection(
              changed, "UMD270-CRITICAL", account), field.getKey());
    }
    final var invalidSequence = rejected.deepCopy();
    invalidSequence.put("msgSeqNum", 0);
    assertThrows(AssertionError.class, () ->
        UnifiedMarketDataIsolationAssertions.requirePausedFixRejection(
            invalidSequence, "UMD270-CRITICAL", account));
  }
}
