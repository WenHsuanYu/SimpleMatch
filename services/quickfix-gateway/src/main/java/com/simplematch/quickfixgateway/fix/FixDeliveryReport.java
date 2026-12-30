package com.simplematch.quickfixgateway.fix;

import java.util.Objects;
import java.util.Optional;

/**
 * Stable FIX Execution Report facts persisted before any uncertain socket delivery.
 *
 * @param header report identity, execution/order status codes, and client-safe text
 * @param fill trade fill quantities, price, and authoritative execution time (present iff trade)
 * @param progress cumulative/remaining order quantities and average execution price
 */
public record FixDeliveryReport(
    ReportHeader header,
    Optional<FillDetails> fill,
    OrderProgress progress) {

  /** Requires trade fill details iff {@code executionType == 'F'}. */
  public FixDeliveryReport {
    Objects.requireNonNull(header, "header");
    Objects.requireNonNull(fill, "fill");
    Objects.requireNonNull(progress, "progress");
    if (header.executionType() == 'F') {
      if (fill.isEmpty()) {
        throw new IllegalArgumentException(
            "FIX trade delivery requires fill details and transactTimeUnixMs");
      }
    } else if (fill.isPresent()) {
      throw new IllegalArgumentException(
          "Non-trade FIX delivery must not carry trade fill details");
    }
  }

  /** Creates a non-trade lifecycle Execution Report (new, cancel, expire). */
  public static FixDeliveryReport lifecycle(ReportHeader header, OrderProgress progress) {
    return new FixDeliveryReport(header, Optional.empty(), progress);
  }

  /** Creates a trade-fill Execution Report carrying authoritative Matching execution time. */
  public static FixDeliveryReport trade(
      ReportHeader header, FillDetails fill, OrderProgress progress) {
    return new FixDeliveryReport(header, Optional.of(Objects.requireNonNull(fill, "fill")),
        progress);
  }

  public String executionId() {
    return header.executionId();
  }

  public char executionType() {
    return header.executionType();
  }

  public char orderStatus() {
    return header.orderStatus();
  }

  public long lastQuantity() {
    return fill.map(FillDetails::lastQuantity).orElse(0L);
  }

  public long lastPriceUnits() {
    return fill.map(FillDetails::lastPriceUnits).orElse(0L);
  }

  public long cumulativeQuantity() {
    return progress.cumulativeQuantity();
  }

  public long leavesQuantity() {
    return progress.leavesQuantity();
  }

  public long averagePriceUnits() {
    return progress.averagePriceUnits();
  }

  public String text() {
    return header.text();
  }

  public Optional<Long> transactTimeUnixMs() {
    return fill.map(FillDetails::transactTimeUnixMs);
  }

  /** Report execution identity, FIX status codes, and client-safe explanation text. */
  public record ReportHeader(
      String executionId, char executionType, char orderStatus, String text) {
    /** Validates FIX executionId and text length invariants. */
    public ReportHeader {
      if (executionId == null || executionId.isBlank() || executionId.length() > 80) {
        throw new IllegalArgumentException("FIX executionId must contain at most 80 characters");
      }
      text = Objects.requireNonNullElse(text, "");
      if (text.length() > 128) {
        throw new IllegalArgumentException("FIX delivery text must contain at most 128 characters");
      }
    }
  }

  /** Trade-specific fill quantity, price, and authoritative Matching execution timestamp. */
  public record FillDetails(long lastQuantity, long lastPriceUnits, long transactTimeUnixMs) {
    /** Validates non-negative trade fill values and execution timestamp. */
    public FillDetails {
      if (lastQuantity < 0 || lastPriceUnits < 0 || transactTimeUnixMs < 0) {
        throw new IllegalArgumentException(
            "FIX trade fill quantities, prices, and transactTimeUnixMs must not be negative");
      }
    }
  }

  /** Cumulative filled shares, remaining leaves shares, and average execution price. */
  public record OrderProgress(
      long cumulativeQuantity, long leavesQuantity, long averagePriceUnits) {
    /** Validates non-negative order progress values. */
    public OrderProgress {
      if (cumulativeQuantity < 0 || leavesQuantity < 0 || averagePriceUnits < 0) {
        throw new IllegalArgumentException(
            "FIX delivery quantities and prices must not be negative");
      }
    }
  }
}
