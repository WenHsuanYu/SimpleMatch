package com.simplematch.quickfixgateway.fix;

import com.simplematch.quickfixgateway.risk.RiskCommandSubmitter;
import com.simplematch.quickfixgateway.risk.RiskSubmissionResult;
import com.simplematch.quickfixgateway.wal.DurableIntentStore;
import com.simplematch.quickfixgateway.wal.WalRecord;
import com.simplematch.quickfixgateway.wal.WalRecoveryState;
import java.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import quickfix.SessionID;

/** Submits durable commands to Risk and renders only outcomes that the gateway can prove. */
final class RiskSubmissionResponder {
  private static final Logger LOGGER = LoggerFactory.getLogger(RiskSubmissionResponder.class);
  private static final String UNKNOWN_OUTCOME_CLIENT_TEXT =
      "SYSTEM_ERROR: order outcome is pending confirmation; no client action is required";

  private final RiskCommandSubmitter riskCommandSubmitter;
  private final FixSessionMessageSender fixSessionMessageSender;
  private final FixMessageMapper fixMessageMapper;
  private final RiskRecoveryStateRecorder recoveryStateRecorder;

  RiskSubmissionResponder(
      RiskCommandSubmitter riskCommandSubmitter,
      FixSessionMessageSender fixSessionMessageSender,
      FixMessageMapper fixMessageMapper,
      DurableIntentStore intentStore) {
    this.riskCommandSubmitter = riskCommandSubmitter;
    this.fixSessionMessageSender = fixSessionMessageSender;
    this.fixMessageMapper = fixMessageMapper;
    this.recoveryStateRecorder = new RiskRecoveryStateRecorder(intentStore);
  }

  RiskSubmissionResult submitNewOrder(
      SessionID sessionId, WalRecord walRecord, Runnable onDefinitiveRejection) {
    final Instant now = Instant.ofEpochMilli(walRecord.createdAtUnixMs());
    final RiskSubmissionResult submission;
    try {
      submission = riskCommandSubmitter.submitNewOrder(walRecord);
    } catch (RuntimeException error) {
      return unknownNewOrder(sessionId, walRecord, now, error);
    }
    recoveryStateRecorder.record(walRecord, submission);
    if (submission.rejected()) {
      onDefinitiveRejection.run();
      sendNewOrderRejection(sessionId, walRecord, businessOutcomeText(submission));
    } else if (submission.unknown()) {
      logUnknownOutcome("submit", walRecord, submission, null);
      sendUnknownNewOrder(sessionId, walRecord, now);
    }
    return submission;
  }

  RiskSubmissionResult submitCancelOrder(
      SessionID sessionId, WalRecord walRecord, String targetOrderId, char ordStatus) {
    final RiskSubmissionResult submission;
    try {
      submission = riskCommandSubmitter.submitCancel(walRecord, targetOrderId);
    } catch (RuntimeException error) {
      return unknownCancelOrder(walRecord, error);
    }
    recoveryStateRecorder.record(walRecord, submission);
    if (submission.rejected()) {
      sendCancelRejection(sessionId, walRecord, ordStatus, businessOutcomeText(submission));
    } else if (submission.unknown()) {
      logUnknownOutcome("cancel", walRecord, submission, null);
    }
    return submission;
  }

  void repeatNewOrder(SessionID sessionId, DurableIntentStore.Entry entry) {
    if (entry.state() == WalRecoveryState.REJECTED) {
      sendNewOrderRejection(sessionId, entry.record(),
          businessOutcomeText(entry.reasonCode(), entry.reasonText()));
    }
  }

  void repeatCancelOrder(SessionID sessionId, DurableIntentStore.Entry entry, char ordStatus) {
    if (entry.state() == WalRecoveryState.REJECTED) {
      sendCancelRejection(sessionId, entry.record(), ordStatus,
          businessOutcomeText(entry.reasonCode(), entry.reasonText()));
    }
  }

  private void sendNewOrderRejection(SessionID sessionId, WalRecord record, String text) {
    fixSessionMessageSender.send(sessionId, fixMessageMapper.buildRejected(
        FixOrderSnapshot.from(record),
        new FixExecutionIdentity(
            new FixExecutionIdentity.ExecutionId("RJ-" + record.recordId()),
            Instant.ofEpochMilli(record.createdAtUnixMs())),
        text));
  }

  void rejectInbound(
      FixInboundValidationFailure failure,
      SessionID sessionId,
      FixCancelOrderReference reference) {
    rejectInbound(failure, sessionId, reference, '8');
  }

  void rejectInbound(
      FixInboundValidationFailure failure,
      SessionID sessionId,
      FixCancelOrderReference reference,
      char ordStatus) {
    fixSessionMessageSender.send(
        sessionId,
        fixMessageMapper.buildOrderCancelReject(
            reference, ordStatus, failure.reasonCode() + ": " + failure.reasonText()));
  }

  private RiskSubmissionResult unknownNewOrder(
      SessionID sessionId, WalRecord walRecord, Instant now, RuntimeException error) {
    final RiskSubmissionResult unknown =
        RiskSubmissionResult.unknown(
            walRecord.orderId(), "RISK_UNAVAILABLE", "risk-service submit failed");
    recoveryStateRecorder.record(walRecord, unknown);
    logUnknownOutcome("submit", walRecord, unknown, error);
    sendUnknownNewOrder(sessionId, walRecord, now);
    return unknown;
  }

  private RiskSubmissionResult unknownCancelOrder(WalRecord walRecord, RuntimeException error) {
    final RiskSubmissionResult unknown =
        RiskSubmissionResult.unknown(
            walRecord.orderId(), "RISK_UNAVAILABLE", "risk-service cancel failed");
    recoveryStateRecorder.record(walRecord, unknown);
    logUnknownOutcome("cancel", walRecord, unknown, error);
    return unknown;
  }

  private void sendUnknownNewOrder(SessionID sessionId, WalRecord walRecord, Instant now) {
    fixSessionMessageSender.send(sessionId, fixMessageMapper.buildPendingNew(
        FixOrderSnapshot.from(walRecord),
        new FixExecutionIdentity(
            new FixExecutionIdentity.ExecutionId("UN-" + walRecord.recordId()), now),
        UNKNOWN_OUTCOME_CLIENT_TEXT));
  }

  private void sendCancelRejection(
      SessionID sessionId, WalRecord walRecord, char ordStatus, String text) {
    fixSessionMessageSender.send(
        sessionId,
        fixMessageMapper.buildOrderCancelReject(
            FixCancelOrderReference.from(walRecord), ordStatus, text));
  }

  private void logUnknownOutcome(
      String operation,
      WalRecord walRecord,
      RiskSubmissionResult submission,
      RuntimeException error) {
    if (error == null) {
      if (LOGGER.isWarnEnabled()) {
        LOGGER.warn(
            "risk-service {} outcome unknown command_id={} order_id={} reason_code={}"
                + " reason_text={}",
            operation,
            walRecord.recordId(),
            walRecord.orderId(),
            submission.reasonCode(),
            submission.reasonText());
      }
      return;
    }
    if (LOGGER.isWarnEnabled()) {
      LOGGER.warn(
          "risk-service {} outcome unknown command_id={} order_id={} reason_code={} reason_text={}",
          operation,
          walRecord.recordId(),
          walRecord.orderId(),
          submission.reasonCode(),
          submission.reasonText(),
          error);
    }
  }

  private String businessOutcomeText(RiskSubmissionResult submission) {
    return businessOutcomeText(submission.reasonCode(), submission.reasonText());
  }

  private String businessOutcomeText(String reasonCode, String reasonText) {
    if (reasonCode == null || reasonCode.isBlank()) {
      return reasonText;
    }
    if (reasonText == null || reasonText.isBlank()) {
      return reasonCode;
    }
    return reasonCode + ": " + reasonText;
  }
}
