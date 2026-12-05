package com.simplematch.marketreference;

import java.util.Objects;

/** Supported immutable Matching fleet dimensions for one trading session. */
public enum MatchingTopologyProfile {
  LOCAL_5_400(5, 400);

  private final int partitionCount;
  private final int maximumBooksPerPartition;

  MatchingTopologyProfile(int partitionCount, int maximumBooksPerPartition) {
    this.partitionCount = partitionCount;
    this.maximumBooksPerPartition = maximumBooksPerPartition;
  }

  /** Returns the number of Matching owners and journal partitions. */
  public int partitionCount() {
    return partitionCount;
  }

  /** Returns the maximum number of instrument order books per owner. */
  public int maximumBooksPerPartition() {
    return maximumBooksPerPartition;
  }

  /** Resolves the only active Matching fleet dimensions, without a fallback. */
  public static MatchingTopologyProfile fromRoutingDimensions(
      int partitionCount, int maximumBooksPerPartition) {
    for (MatchingTopologyProfile profile : values()) {
      if (profile.partitionCount == partitionCount
          && profile.maximumBooksPerPartition == maximumBooksPerPartition) {
        return profile;
      }
    }
    throw new MarketReferenceValidationException(
        "routing policy has unsupported Matching topology");
  }

  /** Requires an artifact policy to match this explicitly selected profile. */
  public void requireRoutingPolicy(RoutingPolicy policy) {
    Objects.requireNonNull(policy, "routing policy is required");
    if (policy.partitionCount() != partitionCount
        || policy.maximumInstrumentsPerPartition() != maximumBooksPerPartition) {
      throw new MarketReferenceValidationException(
          "artifact routing policy has an incompatible topology for " + name());
    }
  }
}
