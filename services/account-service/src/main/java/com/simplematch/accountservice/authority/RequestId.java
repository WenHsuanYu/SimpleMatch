package com.simplematch.accountservice.authority;

import java.util.Objects;
import java.util.UUID;

/** Canonical request/command identity shared across Account reservation boundaries. */
public record RequestId(UUID value) {
  /** Requires a concrete UUID identity. */
  public RequestId {
    Objects.requireNonNull(value, "value");
  }

  /** Creates a request identity from its canonical UUID wire representation. */
  public RequestId(String value) {
    this(AccountId.parseUuid(value, "request_id"));
  }

  /** Returns the canonical string representation used by protobuf and Kafka contracts. */
  public String wireValue() {
    return value.toString();
  }
}
