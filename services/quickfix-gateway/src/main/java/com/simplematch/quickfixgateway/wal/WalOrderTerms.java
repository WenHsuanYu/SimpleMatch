package com.simplematch.quickfixgateway.wal;

import com.simplematch.quickfixgateway.domain.OrderSide;
import com.simplematch.quickfixgateway.domain.OrderType;
import com.simplematch.quickfixgateway.domain.TimeInForce;

/** Gateway-local order terms required by a new-order WAL command. */
public record WalOrderTerms(
    String symbol,
    OrderSide side,
    String quantity,
    String price,
    OrderType orderType,
    TimeInForce tif) {
  /** Requires a normalized, locally complete new-order payload. */
  public WalOrderTerms {
    symbol = WalValidation.requiredText(symbol, "symbol");
    if (side == null) {
      throw new IllegalArgumentException("side must be specified");
    }
    quantity = WalValidation.positiveDecimal(quantity, "quantity");
    if (orderType == null) {
      throw new IllegalArgumentException("order_type must be limit or market");
    }
    price = WalValidation.optionalPositiveDecimal(price, "price");
    if (orderType == OrderType.LIMIT && price.isBlank()) {
      throw new IllegalArgumentException("price is required for a limit order");
    }
    if (tif == null) {
      throw new IllegalArgumentException("tif must be specified");
    }
  }
}
