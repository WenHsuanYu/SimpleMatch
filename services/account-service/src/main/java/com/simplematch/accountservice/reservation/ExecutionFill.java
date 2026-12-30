package com.simplematch.accountservice.reservation;

import com.simplematch.accountservice.authority.AccountAmounts;
import java.math.BigDecimal;
import java.util.Objects;

/**
 * One immutable execution fill applied to a reservation.
 *
 * <p>Quantity and price use different Java types so they cannot be exchanged at a call site.
 *
 * @param quantity the positive filled quantity
 * @param price the positive execution price
 */
public record ExecutionFill(FillQuantity quantity, FillPrice price) {
  /** Requires a complete, validated execution fill. */
  public ExecutionFill {
    Objects.requireNonNull(quantity, "quantity");
    Objects.requireNonNull(price, "price");
    AccountAmounts.reservationAmount(
        price.value().multiply(BigDecimal.valueOf(quantity.value())), "fill_notional");
  }

  /** Returns the execution notional represented by this fill. */
  public BigDecimal notional() {
    return BigDecimal.valueOf(quantity.value()).multiply(price.value());
  }

  /** Positive quantity filled by one execution. */
  public record FillQuantity(long value) {
    /** Requires a positive fill quantity. */
    public FillQuantity {
      if (value <= 0) {
        throw new IllegalArgumentException("fill_quantity must be positive");
      }
    }
  }

  /** Positive execution price. */
  public record FillPrice(BigDecimal value) {
    /** Requires a positive execution price. */
    public FillPrice {
      value = AccountAmounts.positiveReservationAmount(value, "fill_price");
    }
  }
}
