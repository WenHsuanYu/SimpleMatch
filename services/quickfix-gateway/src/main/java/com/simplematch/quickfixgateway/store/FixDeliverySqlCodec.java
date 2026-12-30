package com.simplematch.quickfixgateway.store;

import com.simplematch.quickfixgateway.domain.OrderSide;
import java.util.HexFormat;

/** Converts durable FIX delivery values between their domain and compact SQL representations. */
final class FixDeliverySqlCodec {
  private FixDeliverySqlCodec() {}

  static byte[] binaryIdentity(String value) {
    return HexFormat.of().parseHex(value);
  }

  static int sideCode(OrderSide side) {
    return switch (side) {
      case BUY -> 1;
      case SELL -> 2;
    };
  }

  static OrderSide side(int code) {
    return switch (code) {
      case 1 -> OrderSide.BUY;
      case 2 -> OrderSide.SELL;
      default -> throw new IllegalStateException("stored final FIX delivery side is invalid");
    };
  }
}
