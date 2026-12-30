package com.simplematch.tradingquery.model;

import java.time.LocalDate;

/** Latest projected Account-owned daily buy capacity; exact TWD amounts are decimal strings. */
public record QueryAccountCapacityView(
    String accountId,
    LocalDate tradingDay,
    long revision,
    NotionalLimits notional,
    QueryAccountSource source) {
  /** Exact TWD notional limits serialized as canonical decimal strings. */
  public record NotionalLimits(
      String approved, String reserved, String utilized, String available) {}
}
