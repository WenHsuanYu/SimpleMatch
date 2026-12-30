package com.simplematch.quickfixgateway.wal;

import com.simplematch.contracts.v2.ShareQuantity;
import com.simplematch.contracts.v2.TwdPrice;
import com.simplematch.quickfixgateway.domain.OrderType;
import java.time.Instant;
import java.util.Objects;

/** Validated FIX business facts before allocation of a durable command identity. */
public record FixCommandIntent(
    FixSessionIdentity session,
    WalOrderReference orderReference,
    WalCommand command) {
  /** Normalizes exactly the numeric facts consumed by Risk. */
  public FixCommandIntent {
    Objects.requireNonNull(session);
    Objects.requireNonNull(orderReference);
    Objects.requireNonNull(command);
    if (command instanceof WalCommand.NewOrder order) {
      final WalOrderTerms terms = order.terms();
      final String quantity = Long.toString(ShareQuantity.parse(terms.quantity()).shares());
      final String price = terms.orderType() == OrderType.LIMIT
          ? TwdPrice.ofDecimal(terms.price()).toDecimalString() : "";
      command = new WalCommand.NewOrder(new WalOrderTerms(
          terms.symbol(), terms.side(), quantity, price, terms.orderType(), terms.tif()));
    }
  }

  WalRecord identify(String commandId, Instant receivedAt) {
    return new WalRecord(
        new WalMetadata(commandId, receivedAt.toEpochMilli(), "quickfix-gateway"),
        session, orderReference, command);
  }

  boolean matches(WalRecord original) {
    return session.equals(original.session())
        && orderReference.equals(original.orderReference())
        && command.equals(original.command());
  }
}
