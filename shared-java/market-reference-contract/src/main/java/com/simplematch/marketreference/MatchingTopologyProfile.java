package com.simplematch.marketreference;

import java.util.Objects;

/** Supported immutable Matching fleet dimensions for one trading session. */
public enum MatchingTopologyProfile {
  FIVE_PARTITIONS(5),
  FIFTEEN_PARTITIONS(15);

  private final int partitionCount;

  MatchingTopologyProfile(int partitionCount) {
    this.partitionCount = partitionCount;
  }

  /** Returns the number of Matching owners and journal partitions. */
  public int partitionCount() {
    return partitionCount;
  }

  /** Resolves a supported Matching partition count, without a fallback. */
  public static MatchingTopologyProfile fromPartitionCount(int partitionCount) {
    for (MatchingTopologyProfile profile : values()) {
      if (profile.partitionCount == partitionCount) {
        return profile;
      }
    }
    throw new MarketReferenceValidationException(
        "routing policy has unsupported Matching topology");
  }

  /** Requires an artifact policy to match this explicitly selected profile. */
  public void requireRoutingPolicy(RoutingPolicy policy) {
    Objects.requireNonNull(policy, "routing policy is required");
    if (policy.partitionCount() != partitionCount) {
      throw new MarketReferenceValidationException(
          "artifact routing policy has an incompatible topology for " + name());
    }
  }
}
