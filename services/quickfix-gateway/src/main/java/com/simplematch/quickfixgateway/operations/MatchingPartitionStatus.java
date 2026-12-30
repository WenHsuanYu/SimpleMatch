package com.simplematch.quickfixgateway.operations;

import java.time.Instant;
import java.util.Optional;

/** Gateway-domain observation of one fixed Matching partition owner. */
public record MatchingPartitionStatus(
    OwnerRef owner,
    OperationalComponentState state,
    TradingIdentity identity,
    Progress progress,
    Instant observedAt,
    String reason) {
  /** Validates the normalized facts reported for one Matching partition. */
  public MatchingPartitionStatus {
    owner = OperationalStatusValidation.required(owner, "owner");
    state = OperationalStatusValidation.required(state, "state");
    identity = OperationalStatusValidation.required(identity, "identity");
    progress = OperationalStatusValidation.required(progress, "progress");
    observedAt = OperationalStatusValidation.required(observedAt, "observedAt");
    reason = OperationalStatusValidation.requiredText(reason, "reason");
  }

  /** Identifies one fixed Matching partition and its current owner instance. */
  public record OwnerRef(int partitionId, String ownerId) {
    /** Validates nonnegative partition identity and nonblank owner identifier. */
    public OwnerRef {
      if (partitionId < 0) {
        throw new IllegalArgumentException("partitionId must not be negative");
      }
      ownerId = OperationalStatusValidation.requiredText(ownerId, "ownerId");
    }
  }

  /** Recovery, durable Kafka command-log progress, and native ring capacity for one partition. */
  public record Progress(
      boolean recoveryComplete,
      long committedOffset,
      long endOffset,
      Optional<MatchingNativeCapacity> nativeCapacity) {
    /** Validates nonnegative offsets and nonnull optional native capacity. */
    public Progress {
      committedOffset =
          OperationalStatusValidation.nonNegative(committedOffset, "committedOffset");
      endOffset = OperationalStatusValidation.nonNegative(endOffset, "endOffset");
      nativeCapacity = OperationalStatusValidation.required(nativeCapacity, "nativeCapacity");
    }
  }
}
