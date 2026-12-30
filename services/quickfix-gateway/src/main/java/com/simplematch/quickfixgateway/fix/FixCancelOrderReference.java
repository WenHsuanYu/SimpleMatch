package com.simplematch.quickfixgateway.fix;

import com.simplematch.quickfixgateway.wal.WalRecord;

/** Carries the FIX 4.4 order-correlation identifiers required for a cancel rejection. */
public record FixCancelOrderReference(
    String orderId, String cancelClientOrderId, String originalClientOrderId) {
  /** Extracts the cancel-rejection correlation identifiers from a durable cancel record. */
  static FixCancelOrderReference from(WalRecord record) {
    return new FixCancelOrderReference(
        record.orderId(), record.clOrdId(), record.origClOrdId());
  }
}
