package com.simplematch.quickfixgateway.fix;

import com.simplematch.quickfixgateway.domain.OrderSide;
import com.simplematch.quickfixgateway.domain.OrderType;
import com.simplematch.quickfixgateway.domain.TimeInForce;
import java.util.Optional;
import quickfix.FieldMap;
import quickfix.FieldNotFound;

/** Converts optional inbound FIX fields into the gateway's normalized command values. */
final class FixInboundFieldValues {
  private FixInboundFieldValues() {}

  static Optional<OrderSide> parseSide(char value) {
    return switch (value) {
      case '1' -> Optional.of(OrderSide.BUY);
      case '2' -> Optional.of(OrderSide.SELL);
      default -> Optional.empty();
    };
  }

  static Optional<OrderType> parseOrderType(Character value) {
    if (value == null) {
      return Optional.empty();
    }
    return switch (value) {
      case '1' -> Optional.of(OrderType.MARKET);
      case '2' -> Optional.of(OrderType.LIMIT);
      default -> Optional.empty();
    };
  }

  static Optional<TimeInForce> parseTimeInForce(Character value) {
    if (value == null || value == '0') {
      return Optional.of(TimeInForce.ROD);
    }
    return switch (value) {
      case '3' -> Optional.of(TimeInForce.IOC);
      case '4' -> Optional.of(TimeInForce.FOK);
      default -> Optional.empty();
    };
  }

  static String optionalString(FieldMap fieldMap, int field) throws FieldNotFound {
    return optionalString(fieldMap, field, "");
  }

  static String optionalString(FieldMap fieldMap, int field, String fallback) throws FieldNotFound {
    return fieldMap.isSetField(field) ? fieldMap.getString(field) : fallback;
  }

  static Character optionalChar(FieldMap fieldMap, int field) throws FieldNotFound {
    return fieldMap.isSetField(field) ? fieldMap.getChar(field) : null;
  }
}
