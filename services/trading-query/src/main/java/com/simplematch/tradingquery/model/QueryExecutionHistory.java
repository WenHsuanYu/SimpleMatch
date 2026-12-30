package com.simplematch.tradingquery.model;

import com.simplematch.marketreference.InstrumentRef;
import java.time.LocalDate;
import java.util.Objects;

/** An inclusive trading-day range and a bounded, zero-based history page. */
public record QueryExecutionHistory(
    LocalDate from,
    LocalDate to,
    InstrumentRef instrument,
    QueryExecutionSide side,
    int page,
    int size) {
  /** Rejects invalid ranges and pages before any database access. */
  public QueryExecutionHistory {
    Objects.requireNonNull(from, "from");
    Objects.requireNonNull(to, "to");
    if (from.isAfter(to) || from.getYear() < 1 || to.getYear() > 9999
        || page < 0 || size < 1 || size > 100) {
      throw new IllegalArgumentException("Invalid execution history filter or page");
    }
  }

  /** Uses long arithmetic so a valid integer page cannot overflow its SQL offset. */
  public long offset() {
    return (long) page * size;
  }
}
