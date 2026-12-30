package com.simplematch.quickfixgateway.risk;

import com.simplematch.quickfixgateway.wal.WalRecord;

/** Admits durable Gateway commands through risk-service. */
public interface RiskSubmissionClient {
  /** Submits a durable new-order record to Risk admission. */
  RiskSubmissionResult submitNewOrder(WalRecord command);

  /** Submits a durable cancellation record targeting the original canonical order ID. */
  RiskSubmissionResult submitCancel(WalRecord command, String targetOrderId);
}
