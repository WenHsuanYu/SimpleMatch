package com.simplematch.accountservice.authority;

/** Domain order side independent of generated Protobuf wire enums. */
public enum OrderSide {
  BUY("SIDE_BUY"),
  SELL("SIDE_SELL");

  private final String wireName;

  OrderSide(String wireName) {
    this.wireName = wireName;
  }

  /** Returns the canonical database/wire identifier for this side. */
  public String wireName() {
    return wireName;
  }

  /** Parses the canonical database/wire identifier. */
  public static OrderSide fromWireName(String raw) {
    return switch (raw) {
      case "SIDE_BUY" -> BUY;
      case "SIDE_SELL" -> SELL;
      default -> throw new IllegalArgumentException("unsupported side: " + raw);
    };
  }
}
