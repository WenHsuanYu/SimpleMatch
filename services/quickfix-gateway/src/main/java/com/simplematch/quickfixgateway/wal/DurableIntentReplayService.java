package com.simplematch.quickfixgateway.wal;

import com.simplematch.quickfixgateway.fix.AdmissionGate;
import com.simplematch.quickfixgateway.fix.OrderSessionRegistry;
import com.simplematch.quickfixgateway.risk.RiskCommandSubmitter;
import com.simplematch.quickfixgateway.risk.RiskReconciliationClient;
import com.simplematch.quickfixgateway.risk.RiskReconciliationResult;
import com.simplematch.quickfixgateway.risk.RiskSubmissionResult;
import java.util.ArrayList;
import java.util.List;

/** Reconciles durable FIX intents with Risk before starting normal FIX admission. */
public final class DurableIntentReplayService {
  private final DurableIntentStore store;
  private final RiskCommandSubmitter submitter;
  private final RiskReconciliationClient reconciliation;
  private final OrderSessionRegistry sessions;

  /** Creates recovery using the same durable store as live ingress. */
  public DurableIntentReplayService(
      DurableIntentStore store,
      RiskCommandSubmitter submitter,
      RiskReconciliationClient reconciliation,
      OrderSessionRegistry sessions) {
    this.store = store;
    this.submitter = submitter;
    this.reconciliation = reconciliation;
    this.sessions = sessions;
  }

  /** Restores current-day session context and resolves uncertain commands before readiness. */
  public int replayAll() {
    final List<DurableIntentStore.Entry> entries = store.recoveryEntries();
    reconcileBeforeOpen(entries);
    return entries.size();
  }

  /** Reconciles the closed market's exact snapshot without submitting any command. */
  public List<DurableIntentStore.Entry> prepareOpen() {
    return reconcileBeforeOpen(store.recoveryEntries());
  }

  /**
   * Reconciles current-day non-terminal intents against Risk before Close Barrier publication.
   *
   * <p>Never submits new commands or fabricates rejections for uncertain {@code UNKNOWN} intents.
   *
   * @return remaining non-terminal intents that still block Close Barrier publication
   */
  public List<DurableIntentStore.Entry> reconcileBeforeClose() {
    return reconcileNonTerminal(store.recoveryEntries(), true);
  }

  private List<DurableIntentStore.Entry> reconcileBeforeOpen(
      List<DurableIntentStore.Entry> entries) {
    return reconcileNonTerminal(entries, false);
  }

  private List<DurableIntentStore.Entry> reconcileNonTerminal(
      List<DurableIntentStore.Entry> entries, boolean includePendingInUnresolved) {
    final var unresolved = new ArrayList<DurableIntentStore.Entry>();
    for (DurableIntentStore.Entry entry : entries) {
      final WalRecoveryState state;
      if (entry.state().terminal()) {
        state = entry.state();
      } else {
        requireAuthorizedCancellation(entry);
        state = reconcile(entry);
      }
      restoreSession(entry, state);
      if (includePendingInUnresolved ? !state.terminal() : state == WalRecoveryState.UNKNOWN) {
        unresolved.add(entry);
      }
    }
    return List.copyOf(unresolved);
  }

  /** Resolves only the already reconciled pre-open candidates under the new permission epoch. */
  public void resumeAfterOpen(
      List<DurableIntentStore.Entry> candidates, AdmissionGate gate) {
    final var permission = gate.snapshot();
    for (var candidate : candidates) {
      requireOpen(gate, permission);
      final WalRecord record = candidate.record();
      final var current = store.findExisting(
          new FixCommandIntent(record.session(), record.orderReference(), record.command()))
          .filter(claim -> claim.type() == DurableIntentStore.ClaimType.REPEAT)
          .map(DurableIntentStore.Claim::entry).orElseThrow();
      if (!current.record().recordId().equals(record.recordId())) {
        throw new IllegalStateException("Recovery intent identity changed");
      }
      requireAuthorizedCancellation(current);
      WalRecoveryState state = current.state().terminal() ? current.state() : reconcile(current);
      if (state == WalRecoveryState.UNKNOWN) {
        requireOpen(gate, permission);
        if (record.command() instanceof WalCommand.NewOrder) {
          sessions.restoreAcceptedOrder(
              current.canonicalOrderId(),
              record.session().requireAuthenticatedSessionId(),
              record);
        }
        final RiskSubmissionResult result = switch (record.command()) {
          case WalCommand.NewOrder ignored -> submitter.submitNewOrder(record);
          case WalCommand.Cancel ignored ->
              submitter.submitCancel(record, current.canonicalOrderId());
        };
        state = WalRecoveryState.fromSubmission(result);
        store.recordOutcome(record.recordId(), state, result.reasonCode(), result.reasonText());
        if (state == WalRecoveryState.UNKNOWN) {
          throw new IllegalStateException("Risk outcome remains unknown after intent resubmission");
        }
      }
      restoreSession(current, state);
    }
  }

  private static void requireOpen(AdmissionGate gate,
      AdmissionGate.GateState permission) {
    if (permission.state() != AdmissionGate.State.OPEN
        || !gate.snapshot().equals(permission)) {
      throw new IllegalStateException("Admission permission changed during intent recovery");
    }
  }

  private void restoreSession(DurableIntentStore.Entry entry, WalRecoveryState state) {
    final var record = entry.record();
    if (record.command() instanceof WalCommand.NewOrder) {
      final var sessionId = record.session().requireAuthenticatedSessionId();
      if (state == WalRecoveryState.ACCEPTED || state == WalRecoveryState.PENDING) {
        sessions.restoreAcceptedOrder(entry.canonicalOrderId(), sessionId, record);
      } else if (state == WalRecoveryState.REJECTED) {
        sessions.removeRejectedOrder(entry.canonicalOrderId(), sessionId);
      }
    }
  }

  private WalRecoveryState reconcile(DurableIntentStore.Entry entry) {
    final WalRecord record = entry.record();
    final RiskReconciliationResult outcome = reconciliation.lookupOutcome(record.recordId());
    if (!record.recordId().equals(outcome.commandId())
        || (!outcome.notFound() && !entry.canonicalOrderId().equals(outcome.orderId()))) {
      throw new IllegalStateException("Risk reconciliation identity disagrees with durable intent");
    }
    if (outcome.notFound()) {
      if (entry.state() != WalRecoveryState.UNKNOWN) {
        throw new IllegalStateException("Risk reports no admission for a locally pending command");
      }
      return WalRecoveryState.UNKNOWN;
    }
    final WalRecoveryState state = WalRecoveryState.fromReconciliation(outcome);
    store.recordOutcome(record.recordId(), state, outcome.reasonCode(), outcome.reasonDetail());
    return state;
  }

  private void requireAuthorizedCancellation(DurableIntentStore.Entry entry) {
    final WalRecord record = entry.record();
    if (!(record.command() instanceof WalCommand.Cancel)) {
      return;
    }
    final DurableIntentStore.Entry original = store
        .findOriginal(record.session().requireAuthenticatedSessionId(), record.origClOrdId())
        .filter(DurableIntentStore.Entry::eligibleForCancel)
        .orElseThrow(
            () -> new IllegalStateException("Cancel has no owned durable original intent"));
    final WalRecord order = original.record();
    if (!original.canonicalOrderId().equals(entry.canonicalOrderId())
        || !order.orderId().equals(record.orderId())
        || !order.accountId().equals(record.accountId())
        || !order.brokerCode().equals(record.brokerCode())
        || !order.symbol().equals(record.symbol())
        || !order.side().equals(record.side())) {
      throw new IllegalStateException("Cancel disagrees with its owned durable original intent");
    }
  }
}
