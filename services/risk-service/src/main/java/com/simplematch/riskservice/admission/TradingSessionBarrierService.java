package com.simplematch.riskservice.admission;

import com.simplematch.riskservice.outbox.OutboxRecord;
import com.simplematch.riskservice.outbox.OutboxRepository;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import org.springframework.transaction.support.TransactionTemplate;

/** Persists each complete daily barrier set through Risk's local transaction boundary. */
public final class TradingSessionBarrierService
    implements AdmissionLifecycleTransactions.SessionAdmissionGate {
  private final MatchingBarrierOutboxFactory barriers;
  private final OutboxRepository outbox;
  private final BooleanSupplier hasPendingAdmissions;
  private final TransactionTemplate transactionTemplate;

  /**
   * Creates the application service with an authoritative pending-admission guard before barrier
   * persistence.
   */
  public TradingSessionBarrierService(
      MatchingBarrierOutboxFactory barriers,
      OutboxRepository outbox,
      BooleanSupplier hasPendingAdmissions,
      TransactionTemplate transactionTemplate) {
    this.barriers = Objects.requireNonNull(barriers, "barriers");
    this.outbox = Objects.requireNonNull(outbox, "outbox");
    this.hasPendingAdmissions = Objects.requireNonNull(hasPendingAdmissions, "hasPendingAdmissions");
    this.transactionTemplate = Objects.requireNonNull(transactionTemplate, "transactionTemplate");
  }

  /** Persists the complete Open Barrier set and returns how many records were newly inserted. */
  public int publishOpenBarriers(String tradingSessionId) {
    return publishBarriers(
        barriers.createOpenBarriers(tradingSessionId),
        () ->
            new IllegalStateException(
                "Unresolved pending admissions prevent Open Barrier publication"));
  }

  /** Persists the complete Close Barrier set and returns how many records were newly inserted. */
  public int publishCloseBarriers(String tradingSessionId) {
    return publishBarriers(
        barriers.createCloseBarriers(tradingSessionId),
        () -> new PendingAdmissionsBlockCloseException(tradingSessionId));
  }

  /** Returns whether the active verified session already has all Close Barriers persisted. */
  public boolean isActiveSessionClosed() {
    return isSessionClosed(barriers.activeTradingSessionId());
  }

  /** Returns whether every Close Barrier for {@code tradingSessionId} is durably persisted. */
  public boolean isSessionClosed(String tradingSessionId) {
    final List<UUID> closeIds = barriers.closeBarrierCommandIds(tradingSessionId);
    return outbox.countExisting(closeIds) == closeIds.size();
  }

  @Override
  public boolean isSessionClosed() {
    return isActiveSessionClosed();
  }

  @Override
  public void acquireSharedLock() {
    outbox.lockSessionGate(false);
  }

  private int publishBarriers(
      List<OutboxRecord> records, Supplier<RuntimeException> pendingFailure) {
    final Integer inserted =
        transactionTemplate.execute(
            status -> {
              outbox.lockSessionGate(true);
              if (allPresent(records)) {
                return 0;
              }
              if (hasPendingAdmissions.getAsBoolean()) {
                throw pendingFailure.get();
              }
              return outbox.insertAllIfAbsent(records);
            });
    return Objects.requireNonNull(inserted, "barrier transaction result");
  }

  private boolean allPresent(List<OutboxRecord> records) {
    final List<UUID> commandIds =
        records.stream().map(record -> UUID.fromString(record.eventInfo().eventId())).toList();
    return outbox.countExisting(commandIds) == records.size();
  }
}
