package com.simplematch.quickfixgateway.fix;

import com.simplematch.contracts.v2.V2Identifiers;
import com.simplematch.quickfixgateway.domain.OrderSide;
import com.simplematch.quickfixgateway.wal.FixCommandIntent;
import com.simplematch.quickfixgateway.wal.FixSessionIdentity;
import com.simplematch.quickfixgateway.wal.WalCommand;
import com.simplematch.quickfixgateway.wal.WalOrderReference;
import com.simplematch.quickfixgateway.wal.WalOrderTerms;
import com.simplematch.quickfixgateway.wal.WalRecord;
import java.util.Objects;
import quickfix.FieldNotFound;
import quickfix.Message;
import quickfix.field.Account;
import quickfix.field.ClOrdID;
import quickfix.field.SenderSubID;
import quickfix.field.Symbol;

/** Builds semantic durable commands from validated inbound FIX messages. */
final class FixInboundCommandFactory {
  private FixInboundCommandFactory() {}

  static FixCommandIntent newOrder(
      Message message, FixInboundIdentity identity)
      throws FieldNotFound {
    final String clOrdId = message.getString(ClOrdID.FIELD);
    final String accountId =
        canonicalAccountId(FixInboundFieldValues.optionalString(message, Account.FIELD));
    return new FixCommandIntent(
        new FixSessionIdentity(
            identity.senderCompId(), identity.targetCompId(), identity.authenticatedSessionId()),
        new WalOrderReference(orderIdFor(clOrdId), clOrdId, "", accountId,
            FixInboundFieldValues.optionalString(message.getHeader(), SenderSubID.FIELD)),
        new WalCommand.NewOrder(
            new WalOrderTerms(
                message.getString(Symbol.FIELD),
                FixInboundFieldValues.parseSide(message.getChar(quickfix.field.Side.FIELD))
                    .orElseThrow(() -> new IllegalArgumentException("side must be specified")),
                message.getString(quickfix.field.OrderQty.FIELD),
                FixInboundFieldValues.optionalString(message, quickfix.field.Price.FIELD),
                FixInboundFieldValues.parseOrderType(
                        message.getChar(quickfix.field.OrdType.FIELD))
                    .orElseThrow(
                        () -> new IllegalArgumentException("order_type must be limit or market")),
                FixInboundFieldValues.parseTimeInForce(
                        FixInboundFieldValues.optionalChar(
                            message, quickfix.field.TimeInForce.FIELD))
                    .orElseThrow(() -> new IllegalArgumentException("tif must be specified")))));
  }

  static FixCommandIntent cancelOrder(
      Message message,
      FixInboundIdentity identity,
      WalRecord existing)
      throws FieldNotFound {
    Objects.requireNonNull(existing, "existing");
    final String origClOrdId = message.getString(quickfix.field.OrigClOrdID.FIELD);
    final String cancelClOrdId = message.getString(ClOrdID.FIELD);
    final String symbol =
        FixInboundFieldValues.optionalString(message, Symbol.FIELD, existing.symbol());
    if (!symbol.equals(existing.symbol())) {
      throw new IllegalArgumentException("symbol does not match original order");
    }
    final OrderSide existingSide = existing.side()
        .orElseThrow(() -> new IllegalArgumentException("original order has no side"));
    final Character rawSide =
        FixInboundFieldValues.optionalChar(message, quickfix.field.Side.FIELD);
    final OrderSide side = rawSide == null
        ? existingSide
        : FixInboundFieldValues.parseSide(rawSide).orElse(null);
    if (side != existingSide) {
      throw new IllegalArgumentException("side does not match original order");
    }
    final String accountId =
        canonicalAccountId(
            FixInboundFieldValues.optionalString(message, Account.FIELD, existing.accountId()));
    if (!accountId.equals(existing.accountId())) {
      throw new IllegalArgumentException("account_id does not match original order");
    }
    final String broker = FixInboundFieldValues.optionalString(
        message.getHeader(), SenderSubID.FIELD);
    if (!broker.equals(existing.brokerCode())) {
      throw new IllegalArgumentException("broker code does not match original order");
    }
    return new FixCommandIntent(
        new FixSessionIdentity(
            identity.senderCompId(), identity.targetCompId(), identity.authenticatedSessionId()),
        new WalOrderReference(existing.orderId(), cancelClOrdId, origClOrdId, accountId, broker),
        new WalCommand.Cancel(existing.symbol(), existingSide));
  }

  static String orderIdFor(String clientOrderId) {
    if (clientOrderId == null || clientOrderId.isBlank()) {
      throw new IllegalArgumentException("cl_ord_id must not be blank");
    }
    return "O-" + clientOrderId;
  }

  private static String canonicalAccountId(String rawAccountId) {
    return V2Identifiers.AccountId.parse(rawAccountId).value().toString();
  }
}
