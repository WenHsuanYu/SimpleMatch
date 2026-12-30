package com.simplematch.quickfixgateway.wal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.simplematch.contracts.v2.VenueMic;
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
import java.time.LocalDate;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;
import quickfix.SessionID;

class DurableIntentReplayServiceTest {
  private static final LocalDate DAY = LocalDate.of(2024, 3, 27);
  private static final Instant RECEIVED = Instant.parse("2024-03-27T08:09:10.123Z");
  private static final String ACCOUNT_ID = "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c13";
  private static final SessionID SESSION = new SessionID("FIX.4.4", "XTAI", "T123401");

  private final IntentStoreTestDatabase database = new IntentStoreTestDatabase();

  @ParameterizedTest
  @EnumSource(value = RiskReconciliationResult.Outcome.class, names = {"PENDING", "ACCEPTED"})
  void authoritativeOutcomeRestoresSessionWithoutSubmission(
      RiskReconciliationResult.Outcome outcome) {
    final var risk = mock(RiskSubmissionClient.class);
    final var reconciliation = mock(RiskReconciliationClient.class);
    final var registry = new OrderSessionRegistry();
    final DurableIntentStore.Entry original = persistUnknown();
    when(reconciliation.lookupOutcome(original.record().recordId())).thenReturn(result(original, outcome));
    try (var store = reopen()) {
      assertThat(replay(store, risk, reconciliation, registry).replayAll()).isEqualTo(1);
      assertThat(store.recoveryEntries().getFirst().state().name()).isEqualTo(outcome.name());
      assertThat(registry.find(SESSION, original.canonicalOrderId())).isPresent();
      verifyNoInteractions(risk);
    }
  }

  @Test
  void notFoundUnknownResubmitsExactlyTheCommittedCommand() {
    final var risk = mock(RiskSubmissionClient.class);
    final var reconciliation = mock(RiskReconciliationClient.class);
    final DurableIntentStore.Entry original = persistUnknown();
    when(reconciliation.lookupOutcome(original.record().recordId()))
        .thenReturn(result(original, RiskReconciliationResult.Outcome.NOT_FOUND));
    when(risk.submitNewOrder(any(WalRecord.class)))
        .thenReturn(new RiskSubmissionResult(original.canonicalOrderId(), RiskSubmissionResult.Outcome.ACCEPTED, "", ""));
    try (var store = reopen()) {
      final var recovery = replay(store, risk, reconciliation, new OrderSessionRegistry());
      assertThat(recovery.replayAll()).isEqualTo(1);
      verifyNoInteractions(risk);
      assertThat(store.recoveryEntries().getFirst().state()).isEqualTo(WalRecoveryState.UNKNOWN);
      final var candidates = recovery.prepareOpen();
      final var gate = new AdmissionGate(store::isAvailable);
      assertThat(gate.open()).isTrue();
      recovery.resumeAfterOpen(candidates, gate);
      final var captor = ArgumentCaptor.forClass(WalRecord.class);
      verify(risk).submitNewOrder(captor.capture());
      assertThat(captor.getValue().recordId()).isEqualTo(original.record().recordId());
      assertThat(captor.getValue().orderId()).isEqualTo(original.record().orderId());
      assertThat(captor.getValue().createdAtUnixMs()).isEqualTo(RECEIVED.toEpochMilli());
      assertThat(store.recoveryEntries().getFirst().state()).isEqualTo(WalRecoveryState.ACCEPTED);
    }
  }

  @Test
  void missingPendingOrDisagreeingIdentityFailsClosed() {
    final var risk = mock(RiskSubmissionClient.class);
    final var reconciliation = mock(RiskReconciliationClient.class);
    final DurableIntentStore.Entry original = persistUnknown();
    try (var store = reopen()) {
      store.recordOutcome(original.record().recordId(), WalRecoveryState.PENDING, "", "");
      when(reconciliation.lookupOutcome(original.record().recordId()))
          .thenReturn(result(original, RiskReconciliationResult.Outcome.NOT_FOUND));
      final var replay = replay(store, risk, reconciliation, new OrderSessionRegistry());
      assertThatThrownBy(replay::replayAll).isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("locally pending");
      when(reconciliation.lookupOutcome(original.record().recordId())).thenReturn(
          new RiskReconciliationResult(original.record().recordId(),
              RiskReconciliationResult.Outcome.ACCEPTED, "different-order", "", ""));
      assertThatThrownBy(replay::replayAll).isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("identity disagrees");
      assertThat(store.recoveryEntries().getFirst().state()).isEqualTo(WalRecoveryState.PENDING);
      verifyNoInteractions(risk);
    }
  }

  @Test
  void unknownResubmissionRemainsUnknownAfterManualOpen() {
    final var risk = mock(RiskSubmissionClient.class);
    final var reconciliation = mock(RiskReconciliationClient.class);
    final DurableIntentStore.Entry original = persistUnknown();
    when(reconciliation.lookupOutcome(original.record().recordId()))
        .thenReturn(result(original, RiskReconciliationResult.Outcome.NOT_FOUND));
    when(risk.submitNewOrder(any(WalRecord.class))).thenReturn(
        RiskSubmissionResult.unknown(original.canonicalOrderId(), "TIMEOUT", ""));
    try (var store = reopen()) {
      final var recovery = replay(store, risk, reconciliation, new OrderSessionRegistry());
      assertThat(recovery.replayAll()).isEqualTo(1);
      verifyNoInteractions(risk);
      final var candidates = recovery.prepareOpen();
      final var gate = new AdmissionGate(store::isAvailable);
      assertThat(gate.open()).isTrue();
      assertThatThrownBy(() -> recovery.resumeAfterOpen(candidates, gate))
          .isInstanceOf(IllegalStateException.class)
              .hasMessageContaining("remains unknown");
      assertThat(store.recoveryEntries().getFirst().state()).isEqualTo(WalRecoveryState.UNKNOWN);
    }
  }

  @Test
  void cancelRecoveryResubmitsAgainstDurableOriginalIdentity() {
    final var risk = mock(RiskSubmissionClient.class);
    final var reconciliation = mock(RiskReconciliationClient.class);
    final DurableIntentStore.Entry original = persistUnknown();
    final DurableIntentStore.Entry cancel;
    try (var store = reopen()) {
      store.recordOutcome(original.record().recordId(), WalRecoveryState.ACCEPTED, "", "");
      cancel = store.claim(new FixCommandIntent(identity(),
          new WalOrderReference("O-C1", "CXL-1", "C1", ACCOUNT_ID, "1234"),
          new WalCommand.Cancel("2330", OrderSide.BUY)),
              RECEIVED).entry();
    }
    when(reconciliation.lookupOutcome(cancel.record().recordId()))
        .thenReturn(result(cancel, RiskReconciliationResult.Outcome.NOT_FOUND));
    when(risk.submitCancel(any(WalRecord.class), any()))
        .thenReturn(new RiskSubmissionResult(original.canonicalOrderId(), RiskSubmissionResult.Outcome.ACCEPTED, "", ""));
    try (var store = reopen()) {
      final var recovery = replay(store, risk, reconciliation, new OrderSessionRegistry());
      assertThat(recovery.replayAll()).isEqualTo(2);
      verifyNoInteractions(risk);
      final var candidates = recovery.prepareOpen();
      final var gate = new AdmissionGate(store::isAvailable);
      assertThat(gate.open()).isTrue();
      recovery.resumeAfterOpen(candidates, gate);
      final var captor = ArgumentCaptor.forClass(WalRecord.class);
      verify(risk).submitCancel(captor.capture(), any());
      assertThat(captor.getValue().recordId()).isEqualTo(cancel.record().recordId());
      assertThat(captor.getValue().origClOrdId()).isEqualTo("C1");
      assertThat(captor.getValue().symbol()).isEqualTo("2330");
      assertThat(captor.getValue().side()).contains(OrderSide.BUY);
    }
  }

  @Test
  void previousUnresolvedDayCannotBeReinterpreted() {
    persistUnknown();
    final var risk = mock(RiskSubmissionClient.class);
    final var reconciliation = mock(RiskReconciliationClient.class);
    try (var store = database.open(DAY.plusDays(1), VenueMic.XTAI)) {
      assertThatThrownBy(() -> replay(store, risk, reconciliation, new OrderSessionRegistry())
          .replayAll()).isInstanceOf(IllegalStateException.class)
              .hasMessageContaining("Prior trading day");
      verifyNoInteractions(risk, reconciliation);
    }
  }

  @Test
  void changedVenueCannotReinterpretCommittedIntent() {
    persistUnknown();
    try (var store = database.open(DAY, VenueMic.ROCO)) {
      assertThatThrownBy(store::recoveryEntries).isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("venue disagrees");
    }
  }

  private DurableIntentStore.Entry persistUnknown() {
    try (var store = reopen()) {
      return store.claim(new FixCommandIntent(identity(),
          new WalOrderReference("O-C1", "C1", "", ACCOUNT_ID, "1234"),
          new WalCommand.NewOrder(new WalOrderTerms("2330", OrderSide.BUY, "10", "100",
              OrderType.LIMIT, TimeInForce.ROD))), RECEIVED).entry();
    }
  }

  private DurableIntentStore reopen() {
    return database.open(DAY, VenueMic.XTAI);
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
