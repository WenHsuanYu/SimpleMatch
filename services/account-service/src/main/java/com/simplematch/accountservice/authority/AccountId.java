package com.simplematch.accountservice.authority;

import java.util.Objects;
import java.util.UUID;

/** Canonical account identity owned by the Account domain. */
public record AccountId(UUID value) {
  /** Requires a concrete UUID identity. */
  public AccountId {
    Objects.requireNonNull(value, "value");
  }

  /** Parses the canonical UUID representation used at service boundaries. */
  public static AccountId parse(String raw) {
    return new AccountId(parseUuid(raw, "account_id"));
  }

  /** Parses a required canonical UUID string for Account boundary identities. */
  public static UUID parseUuid(String raw, String fieldName) {
    if (raw == null || raw.isBlank()) {
      throw new IllegalArgumentException(fieldName + " is required");
    }
    try {
      return UUID.fromString(raw);
    } catch (IllegalArgumentException invalid) {
      throw new IllegalArgumentException(fieldName + " must be a UUID", invalid);
    }
  }

  /** Returns the canonical string representation used by protobuf and Kafka contracts. */
  public String wireValue() {
    return value.toString();
  }
}
