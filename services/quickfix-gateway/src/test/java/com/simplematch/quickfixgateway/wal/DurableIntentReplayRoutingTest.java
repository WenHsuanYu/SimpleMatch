package com.simplematch.quickfixgateway.wal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.simplematch.quickfixgateway.domain.OrderSide;
import com.simplematch.quickfixgateway.domain.OrderType;
import com.simplematch.quickfixgateway.domain.TimeInForce;
import com.simplematch.quickfixgateway.fix.AdmissionGate;
import com.simplematch.quickfixgateway.fix.OrderSessionRegistry;
import com.simplematch.quickfixgateway.risk.RiskCommandSubmitter;
import com.simplematch.quickfixgateway.risk.RiskReconciliationClient;
import com.simplematch.quickfixgateway.risk.RiskReconciliationResult;
import com.simplematch.quickfixgateway.risk.RiskSubmissionClient;
import com.simplematch.quickfixgateway.risk.RiskSubmissionResult;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import quickfix.SessionID;

/** Verifies recovery routing at the Risk boundary without external infrastructure. */
class DurableIntentReplayRoutingTest {
  private static final Instant RECEIVED = Instant.parse("2024-03-27T08:09:10.123Z");
  private static final String ACCOUNT_ID = "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c13";
  private static final SessionID SESSION = new SessionID("FIX.4.4", "XTAI", "T123401");

  @Test
  void authorizedResubmissionPublishesRouteBeforeRiskCanEmitMatching() {
    final var record = new FixCommandIntent(identity(),
        new WalOrderReference("O-C1", "C1", "", ACCOUNT_ID, "1234"),
        new WalCommand.NewOrder(new WalOrderTerms("2330", OrderSide.BUY, "10", "100",
            OrderType.LIMIT, TimeInForce.ROD)))
        .identify("0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c11", RECEIVED);
    final var original = new DurableIntentStore.Entry(record,
        record.recordId(), WalRecoveryState.UNKNOWN, "", "");
    final var store = mock(DurableIntentStore.class);
    when(store.recoveryEntries()).thenReturn(List.of(original));
    when(store.findExisting(any())).thenReturn(Optional.of(
        new DurableIntentStore.Claim(DurableIntentStore.ClaimType.REPEAT, original)));
    final var risk = mock(RiskSubmissionClient.class);
    final var reconciliation = mock(RiskReconciliationClient.class);
    when(reconciliation.lookupOutcome(record.recordId()))
        .thenReturn(result(original, RiskReconciliationResult.Outcome.NOT_FOUND));
    final var registry = new OrderSessionRegistry();
    when(risk.submitNewOrder(any(WalRecord.class))).thenAnswer(call -> {
      assertThat(registry.find(SESSION, original.canonicalOrderId())).isPresent();
      return new RiskSubmissionResult(original.canonicalOrderId(), RiskSubmissionResult.Outcome.ACCEPTED, "", "");
    });
    final var recovery = replay(store, risk, reconciliation, registry);
    final var candidates = recovery.prepareOpen();
    assertThat(registry.find(original.canonicalOrderId())).isEmpty();
    verifyNoInteractions(risk);
    final var gate = new AdmissionGate();
    assertThat(gate.open()).isTrue();

    recovery.resumeAfterOpen(candidates, gate);

    verify(risk).submitNewOrder(any(WalRecord.class));
    assertThat(registry.find(SESSION, original.canonicalOrderId())).isPresent();
  }

  @Test
  void confirmedRiskRejectionClearsProvisionalRoute() {
    final var record = new FixCommandIntent(identity(),
        new WalOrderReference("O-C1", "C1", "", ACCOUNT_ID, "1234"),
        new WalCommand.NewOrder(new WalOrderTerms("2330", OrderSide.BUY, "10", "100",
            OrderType.LIMIT, TimeInForce.ROD)))
        .identify("0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c11", RECEIVED);
    final var original = new DurableIntentStore.Entry(record,
        record.recordId(), WalRecoveryState.UNKNOWN, "", "");
    final var store = mock(DurableIntentStore.class);
    when(store.recoveryEntries()).thenReturn(List.of(original));
    final var risk = mock(RiskSubmissionClient.class);
    final var reconciliation = mock(RiskReconciliationClient.class);
    when(reconciliation.lookupOutcome(record.recordId()))
        .thenReturn(result(original, RiskReconciliationResult.Outcome.REJECTED));
    final var registry = new OrderSessionRegistry();
    registry.restoreAcceptedOrder(original.canonicalOrderId(), SESSION, record);

    replay(store, risk, reconciliation, registry).prepareOpen();

    assertThat(registry.find(original.canonicalOrderId())).isEmpty();
    verifyNoInteractions(risk);
  }

  private FixSessionIdentity identity() {
    return new FixSessionIdentity("T123401", "XTAI", SESSION.toString());
  }

  private DurableIntentReplayService replay(
      DurableIntentStore store, RiskSubmissionClient risk,
      RiskReconciliationClient reconciliation, OrderSessionRegistry registry) {
    return new DurableIntentReplayService(store,
        new RiskCommandSubmitter(risk), reconciliation, registry);
  }

  private RiskReconciliationResult result(
      DurableIntentStore.Entry entry, RiskReconciliationResult.Outcome outcome) {
    return new RiskReconciliationResult(entry.record().recordId(), outcome,
        outcome == RiskReconciliationResult.Outcome.NOT_FOUND ? "" : entry.canonicalOrderId(),
            "", "");
  }
}
