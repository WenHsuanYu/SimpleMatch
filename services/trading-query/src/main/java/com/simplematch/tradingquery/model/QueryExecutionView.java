package com.simplematch.tradingquery.model;

import java.time.LocalDate;

/** Versioned read-side execution projection. */
public record QueryExecutionView(
    String tradeId,
    QueryOrderIdentity order,
    FillTerms fill,
    ExecutionSource source) {
  /** Execution quantities and pricing in shares and minor currency units. */
  public record FillTerms(
      long fillQuantityShares,
      long fillPriceUnits,
      long cumulativeQuantityShares,
      long leavesQuantityShares,
      long averagePriceUnits) {}

  /** Source event and execution-time provenance for a trade fill. */
  public record ExecutionSource(String eventId, long executedAtUnixMs, LocalDate tradingDay) {}
}
