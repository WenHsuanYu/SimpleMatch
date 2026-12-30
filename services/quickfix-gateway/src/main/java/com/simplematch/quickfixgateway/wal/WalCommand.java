package com.simplematch.quickfixgateway.wal;

import com.simplematch.quickfixgateway.domain.OrderSide;
import java.util.Objects;
import java.util.Optional;

/** Command-specific facts carried by one durable inbound FIX command. */
public sealed interface WalCommand permits WalCommand.NewOrder, WalCommand.Cancel {
  /** A new order with complete order terms. */
  record NewOrder(WalOrderTerms terms) implements WalCommand {
    /** Requires complete new-order terms. */
    public NewOrder {
      Objects.requireNonNull(terms, "terms");
    }
  }

  /** A cancellation with the durable order context required by v2 admission. */
  record Cancel(String symbol, Optional<OrderSide> side) implements WalCommand {
    /** Normalizes nullable context while preserving explicit values. */
    public Cancel {
      symbol = symbol == null ? "" : symbol;
      side = side == null ? Optional.empty() : side;
    }

    /** Convenience constructor when an explicit order side is present (or null if absent). */
    public Cancel(String symbol, OrderSide side) {
      this(symbol, Optional.ofNullable(side));
    }

    /** Returns whether this cancellation carries complete v2 admission context. */
    public boolean hasOrderContext() {
      return !symbol.isBlank() && side.isPresent();
    }
  }
}
