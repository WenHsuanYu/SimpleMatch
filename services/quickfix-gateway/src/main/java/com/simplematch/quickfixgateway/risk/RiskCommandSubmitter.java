package com.simplematch.quickfixgateway.risk;

import com.simplematch.contracts.v2.DomainValidationException;
import com.simplematch.quickfixgateway.wal.WalRecord;
import java.util.Objects;

/** Submits durable Gateway commands through the transport-neutral Risk admission seam. */
public final class RiskCommandSubmitter {
  private final RiskSubmissionClient submissionClient;

  /** Creates the durable-WAL Risk submission boundary. */
  public RiskCommandSubmitter(RiskSubmissionClient submissionClient) {
    this.submissionClient = Objects.requireNonNull(submissionClient, "submissionClient");
  }

  /** Submits one durable new order. */
  public RiskSubmissionResult submitNewOrder(WalRecord record) {
    try {
      return clientFacing(record, submissionClient.submitNewOrder(record));
    } catch (DomainValidationException invalid) {
      return invalidCommand(record, invalid);
    }
  }

  /** Submits one durable cancellation targeting the original canonical order ID. */
  public RiskSubmissionResult submitCancel(WalRecord record, String targetOrderId) {
    try {
      return clientFacing(record, submissionClient.submitCancel(record, targetOrderId));
    } catch (DomainValidationException invalid) {
      return invalidCommand(record, invalid);
    }
  }

  private RiskSubmissionResult clientFacing(WalRecord record, RiskSubmissionResult result) {
    return new RiskSubmissionResult(
        record.orderId(), result.outcome(), result.reasonCode(), result.reasonText());
  }

  private RiskSubmissionResult invalidCommand(WalRecord record, DomainValidationException invalid) {
    return new RiskSubmissionResult(
        record.orderId(),
        RiskSubmissionResult.Outcome.REJECTED,
        "INVALID_COMMAND",
        invalid.getMessage());
  }
}
