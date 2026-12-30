package com.simplematch.riskservice.admission;

import com.simplematch.riskservice.config.RiskProperties;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

/** Owns scheduled retry orchestration for pending Admission aggregates. */
@Service
public final class PendingAdmissionRecovery {
  private static final Logger LOGGER = LoggerFactory.getLogger(PendingAdmissionRecovery.class);

  private final AccountReservationClient account;
  private final AdmissionLifecycleTransactions lifecycleTransactions;
  private final RiskProperties.PendingRecoveryProperties recovery;

  /** Creates the recovery module from configured Spring operational properties. */
  @Autowired
  public PendingAdmissionRecovery(
      AccountReservationClient account,
      AdmissionLifecycleTransactions lifecycleTransactions,
      RiskProperties properties) {
    this(account, lifecycleTransactions, properties.pendingRecovery());
  }

  /** Creates the recovery module with default age and batch size for direct tests. */
  public PendingAdmissionRecovery(
      AccountReservationClient account,
      AdmissionLifecycleTransactions lifecycleTransactions) {
    this(account, lifecycleTransactions, RiskProperties.PendingRecoveryProperties.defaults());
  }

  private PendingAdmissionRecovery(
      AccountReservationClient account,
      AdmissionLifecycleTransactions lifecycleTransactions,
      RiskProperties.PendingRecoveryProperties recovery) {
    this.account = account;
    this.lifecycleTransactions = lifecycleTransactions;
    this.recovery = recovery;
  }

  /**
   * Retries one bounded batch of old pending admissions.
   *
   * <p>Remote reservation work happens before the local terminal transaction. A failure for one
   * row is isolated so the row remains eligible for a later pass and does not prevent other rows
   * from progressing.
   *
   * @return the number of rows finalized during this pass
   */
  @Scheduled(fixedDelayString = "${simplematch.risk-service.pending-recovery.interval:30s}")
  public int recover() {
    final List<AdmissionJournalEntry> pending =
        lifecycleTransactions.findPendingOlderThan(recovery.age(), recovery.batchSize());
    int recovered = 0;
    for (AdmissionJournalEntry entry : pending) {
      final AdmissionCommand command = entry.command();
      try {
        final ReservationOutcome outcome =
            command.order().isCancellation()
                ? ReservationOutcome.ACCEPTED
                : account.reserve(command);
        lifecycleTransactions.finalizeAdmission(command.identity().commandId().value(), outcome);
        recovered++;
      } catch (RuntimeException failure) {
        if (LOGGER.isWarnEnabled()) {
          LOGGER.warn(
              "Pending admission recovery attempt failed: "
                  + "command_id={} order_id={} account_id={} state_remains_pending=unknown",
              command.identity().commandId().value(),
              command.identity().orderId().value(),
              command.identity().accountId().value(),
              failure);
        }
      }
    }
    return recovered;
  }
}
