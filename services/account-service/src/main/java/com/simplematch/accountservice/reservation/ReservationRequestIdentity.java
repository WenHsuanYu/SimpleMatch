package com.simplematch.accountservice.reservation;

import com.simplematch.accountservice.authority.OrderId;
import com.simplematch.accountservice.authority.RequestId;
import java.util.Objects;
import java.util.UUID;

/**
 * Request-level identifiers for a synchronous reservation command.
 *
 * @param requestId the idempotent request identifier
 * @param orderId the order identifier
 * @param accountId the canonical account identifier
 */
public record ReservationRequestIdentity(
    RequestId requestId, OrderId orderId, AccountId accountId) {
  /** Requires every typed identifier. */
  public ReservationRequestIdentity {
    Objects.requireNonNull(requestId, "requestId");
    Objects.requireNonNull(orderId, "orderId");
    Objects.requireNonNull(accountId, "accountId");
    if (!requestId.value().equals(orderId.value())) {
      throw new IllegalArgumentException("request_id must equal order_id");
    }
  }

  /** Account-domain identity used by the synchronous reservation boundary. */
  public record AccountId(com.simplematch.accountservice.authority.AccountId canonical) {
    /** Parses a UUID identifier at a text boundary. */
    public AccountId(String value) {
      this(com.simplematch.accountservice.authority.AccountId.parse(value));
    }

    /** Wraps an already-parsed UUID account identifier. */
    public AccountId(UUID value) {
      this(new com.simplematch.accountservice.authority.AccountId(value));
    }

    /** Requires a canonical Account-domain identity. */
    public AccountId {
      Objects.requireNonNull(canonical, "canonical");
    }

    /** Returns the canonical wire representation. */
    public String value() {
      return canonical.wireValue();
    }
  }
}
