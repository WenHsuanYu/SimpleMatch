package com.simplematch.tradingquery.model;

import java.time.LocalDate;

/** Versioned read-side order projection. */
public record QueryOrderView(
    QueryOrderIdentity order,
    String state,
    long leavesQuantityShares,
    SourceStamp source) {
  /** Source projection event and trading-day provenance for an order snapshot. */
  public record SourceStamp(String lastEventId, long updatedAtUnixMs, LocalDate tradingDay) {}
}
