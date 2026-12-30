package com.simplematch.quickfixgateway.fix;

import com.simplematch.quickfixgateway.risk.RiskSubmissionResult;
import com.simplematch.quickfixgateway.wal.DurableIntentStore;
import com.simplematch.quickfixgateway.wal.WalRecord;
import com.simplematch.quickfixgateway.wal.WalRecoveryState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Records local recovery knowledge without changing authoritative Risk outcomes. */
final class RiskRecoveryStateRecorder {
  private static final Logger LOGGER = LoggerFactory.getLogger(RiskRecoveryStateRecorder.class);

  private final DurableIntentStore intentStore;

  RiskRecoveryStateRecorder(DurableIntentStore intentStore) {
    this.intentStore = intentStore;
  }

  void record(WalRecord walRecord, RiskSubmissionResult submission) {
    try {
      intentStore.recordOutcome(
          walRecord.recordId(), WalRecoveryState.fromSubmission(submission),
          submission.reasonCode(), submission.reasonText());
    } catch (RuntimeException failure) {
      // The store has fenced subsequent ingress. Preserve this command's authoritative reply;
      // restart must reconcile any uncertain durable outcome before admitting more commands.
      if (LOGGER.isErrorEnabled()) {
        LOGGER.error(
            "Gateway could not save the durable intent state. command_id={} order_id={} outcome={}",
            walRecord.recordId(),
            walRecord.orderId(),
            submission.outcome(),
            failure);
      }
    }
  }
}
