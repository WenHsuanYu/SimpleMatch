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
    // Historical approved Standard artifacts must remain readable as immutable parent
    // provenance; current startup independently requires the sole Local topology.
    if (!(partitionCount == MatchingTopologyProfile.LOCAL_5_400.partitionCount()
        && maximumInstrumentsPerPartition
            == MatchingTopologyProfile.LOCAL_5_400.maximumBooksPerPartition())
        && !(partitionCount == 15 && maximumInstrumentsPerPartition == 150)) {
      throw new MarketReferenceValidationException(
          "routing policy has unsupported Matching topology");
    }
    assignments =
        List.copyOf(
            Objects.requireNonNull(assignments, "routing assignments are required").stream()
                .sorted(Comparator.comparing(RoutingAssignment::instrument))
                .toList());
  }
}
