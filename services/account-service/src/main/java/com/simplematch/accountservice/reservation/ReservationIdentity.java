package com.simplematch.accountservice.reservation;

import com.simplematch.accountservice.authority.OrderId;
import com.simplematch.accountservice.authority.RequestId;
import java.util.Objects;

/**
 * Stable identity of one account reservation across synchronous requests and lifecycle events.
 *
 * @param requestId the idempotent request identifier (primary key, equal to orderId)
 * @param orderId the order that owns the reservation
 */
public record ReservationIdentity(RequestId requestId, OrderId orderId) {
  /** Requires typed identity components that agree on the unified order/request UUID. */
  public ReservationIdentity {
    Objects.requireNonNull(requestId, "requestId");
    Objects.requireNonNull(orderId, "orderId");
    if (!requestId.value().equals(orderId.value())) {
      throw new IllegalArgumentException("request_id must equal order_id");
    }
  }
}
