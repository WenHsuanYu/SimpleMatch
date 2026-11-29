package com.simplematch.marketreference;

import java.util.Comparator;
import java.util.List;
import java.util.Objects;

/** Complete artifact-owned routing policy for the fixed Matching fleet. */
public record RoutingPolicy(
    String algorithmVersion,
    int partitionCount,
    int maximumInstrumentsPerPartition,
    List<RoutingAssignment> assignments) {
  /** Validates static topology dimensions and canonical assignment ordering. */
  public RoutingPolicy {
    if (algorithmVersion == null || algorithmVersion.isBlank()) {
      throw new MarketReferenceValidationException("routing algorithm version is required");
    }
    MatchingTopologyProfile.fromRoutingDimensions(
        partitionCount, maximumInstrumentsPerPartition);
    assignments =
        List.copyOf(
            Objects.requireNonNull(assignments, "routing assignments are required").stream()
                .sorted(Comparator.comparing(RoutingAssignment::instrument))
                .toList());
  }
}
