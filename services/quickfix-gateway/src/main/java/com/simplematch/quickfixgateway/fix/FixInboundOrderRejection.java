package com.simplematch.quickfixgateway.fix;

import com.simplematch.quickfixgateway.domain.OrderSide;
import java.util.Optional;
import quickfix.FieldNotFound;
import quickfix.Message;
import quickfix.field.ClOrdID;
import quickfix.field.OrderQty;
import quickfix.field.Symbol;

/** Holds optional inbound order facts needed to render a rejection for malformed FIX. */
record FixInboundOrderRejection(
    String orderId, String clOrdId, String symbol, Optional<OrderSide> side, String quantity) {
  FixInboundOrderRejection {
    side = side == null ? Optional.empty() : side;
  }

  /** Extracts only available wire values so malformed input can still receive a FIX reject. */
  static FixInboundOrderRejection from(Message message) throws FieldNotFound {
    final String clOrdId = FixInboundFieldValues.optionalString(message, ClOrdID.FIELD);
    final Character rawSide =
        FixInboundFieldValues.optionalChar(message, quickfix.field.Side.FIELD);
    return new FixInboundOrderRejection(
        clOrdId.isBlank() ? "UNKNOWN" : FixInboundCommandFactory.orderIdFor(clOrdId),
        clOrdId,
        FixInboundFieldValues.optionalString(message, Symbol.FIELD),
        rawSide == null ? Optional.empty() : FixInboundFieldValues.parseSide(rawSide),
        FixInboundFieldValues.optionalString(message, OrderQty.FIELD));
  }
}
