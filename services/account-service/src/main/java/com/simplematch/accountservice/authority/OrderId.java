package com.simplematch.accountservice.authority;

import java.util.Objects;
import java.util.UUID;

/** Canonical order identity shared across Account reservation and Matching boundaries. */
public record OrderId(UUID value) {
  /** Requires a concrete UUID identity. */
  public OrderId {
    Objects.requireNonNull(value, "value");
  }

  /** Creates an order identity from its canonical UUID wire representation. */
  public OrderId(String value) {
    this(AccountId.parseUuid(value, "order_id"));
  }

  /** Returns the canonical string representation used by protobuf and Kafka contracts. */
  public String wireValue() {
    return value.toString();
  }
}
