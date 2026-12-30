package com.simplematch.accountservice.authority;

/** Encodes Account domain aggregates into opaque outbox payloads without exposing Protobuf. */
public interface AccountLifecycleEventEncoder {
  /** Encodes a reservation lifecycle event for the account.lifecycle outbox destination. */
  AccountLifecycleOutbox encodeReservation(
      AccountReservation reservation, String reasonCode, long createdAtUnixMs);

  /** Encodes a daily capacity snapshot for the account.lifecycle outbox destination. */
  AccountLifecycleOutbox encodeCapacity(AccountLimit limit);
}
