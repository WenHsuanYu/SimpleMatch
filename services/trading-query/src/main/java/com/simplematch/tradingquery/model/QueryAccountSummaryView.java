package com.simplematch.tradingquery.model;

/** Versioned read-side Account lifecycle summary. */
public record QueryAccountSummaryView(
    String accountId,
    String lifecycleState,
    ReservedExposure reserved,
    StatusReason reason,
    QueryAccountSource source) {
  /** Reserved notional and share exposure for the account. */
  public record ReservedExposure(long notionalUnits, long quantityShares) {}

  /** Optional reason code and detail for the latest account lifecycle transition. */
  public record StatusReason(String code, String detail) {
    /** Returns {@code null} when both code and detail are absent or empty. */
    public static StatusReason ofNullable(String code, String detail) {
      final boolean hasCode = code != null && !code.isEmpty();
      final boolean hasDetail = detail != null && !detail.isEmpty();
      return hasCode || hasDetail ? new StatusReason(code, detail) : null;
    }
  }
}
