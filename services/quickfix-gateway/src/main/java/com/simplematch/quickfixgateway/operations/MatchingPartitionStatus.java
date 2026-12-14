package com.simplematch.quickfixgateway.operations;

import java.time.Instant;
import java.util.Optional;

/** Gateway-domain observation of one fixed Matching partition owner. */
public record MatchingPartitionStatus(
    int partitionId,
    String ownerId,
    OperationalComponentState state,
    TradingIdentity identity,
    boolean ownershipPermit,
    boolean recoveryComplete,
    long committedOffset,
    long endOffset,
    Instant observedAt,
    String reason,
    Optional<MatchingNativeCapacity> nativeCapacity) {
  /** Validates the normalized facts reported for one Matching partition. */
  public MatchingPartitionStatus {
    if (partitionId < 0) {
      throw new IllegalArgumentException("partitionId must not be negative");
    }
    ownerId = OperationalStatusValidation.requiredText(ownerId, "ownerId");
    state = OperationalStatusValidation.required(state, "state");
    identity = OperationalStatusValidation.required(identity, "identity");
    committedOffset = OperationalStatusValidation.nonNegative(committedOffset, "committedOffset");
    endOffset = OperationalStatusValidation.nonNegative(endOffset, "endOffset");
    observedAt = OperationalStatusValidation.required(observedAt, "observedAt");
    reason = OperationalStatusValidation.requiredText(reason, "reason");
    nativeCapacity = OperationalStatusValidation.required(nativeCapacity, "nativeCapacity");
  }

  /** Preserves legacy source-independent fixtures without claiming Native capacity authority. */
  public MatchingPartitionStatus(
      int partitionId, String ownerId, OperationalComponentState state,
      TradingIdentity identity, boolean ownershipPermit, boolean recoveryComplete,
      long committedOffset, long endOffset, Instant observedAt, String reason) {
    this(partitionId, ownerId, state, identity, ownershipPermit, recoveryComplete,
        committedOffset, endOffset, observedAt, reason, Optional.empty());
  }
}
