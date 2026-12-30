package com.simplematch.quickfixgateway.fix;

import com.simplematch.contracts.matching.runtime.v1.MatchingEventKey;

/**
 * Stable identities for one client-facing final Matching Event delivery.
 *
 * @param eventId 20-byte composite Matching Event key as 40-char lowercase hex
 * @param deliveryIndex deterministic position within the event
 */
public record FixDeliveryIdentity(String eventId, int deliveryIndex) {
  /** Requires canonical binary-backed event identity and a bounded event-local index. */
  public FixDeliveryIdentity {
    if (!MatchingEventKey.isValidHex(eventId)) {
      throw new IllegalArgumentException("eventId must be canonical 40-char lowercase hex");
    }
    if (deliveryIndex < 0 || deliveryIndex > 1) {
      throw new IllegalArgumentException("deliveryIndex must be between 0 and 1");
    }
  }
}
