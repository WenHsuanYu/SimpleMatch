package com.simplematch.marketreference;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/** Deterministically allocates today's symbols, independent of every earlier trading day. */
public final class StableRoutingAllocator {
  /** Preserved runtime algorithm identifier for the deterministic least-loaded assignment. */
  public static final String ALGORITHM_VERSION = "stable-least-loaded-v1";
  /** Number of fixed Matching owners. */
  public static final int PARTITION_COUNT = 5;
  /** Maximum symbols assigned to an owner. */
  public static final int MAXIMUM_INSTRUMENTS_PER_PARTITION = 400;

  private final MatchingTopologyProfile profile;

  /** Creates an allocator for the sole active Local topology. */
  public StableRoutingAllocator() {
    this(MatchingTopologyProfile.LOCAL_5_400);
  }

  /** Creates a deterministic allocator for an explicitly selected topology. */
  public StableRoutingAllocator(MatchingTopologyProfile profile) {
    this.profile = Objects.requireNonNull(profile, "Matching topology is required");
  }

  /** Allocates today's complete eligible universe with stable sorting and bounded load. */
  public RoutingPolicy allocate(List<ArtifactInstrument> instruments) {
    Objects.requireNonNull(instruments, "current instruments are required");
    final List<ArtifactInstrument> eligible =
        instruments.stream()
            .filter(instrument -> instrument.eligibility() == InstrumentEligibility.ELIGIBLE)
            .sorted(Comparator.comparing(ArtifactInstrument::instrument))
            .toList();
    validateEligibleUniverse(eligible);
    final int[] loads = new int[profile.partitionCount()];
    final List<RoutingAssignment> assignments = new ArrayList<>(eligible.size());
    for (ArtifactInstrument instrument : eligible) {
      final int owner = leastLoadedPartition(loads);
      assignments.add(new RoutingAssignment(instrument.instrument(), owner));
      loads[owner]++;
    }
    return new RoutingPolicy(
        ALGORITHM_VERSION,
        profile.partitionCount(),
        profile.maximumBooksPerPartition(),
        assignments);
  }

  private void validateEligibleUniverse(List<ArtifactInstrument> eligible) {
    final int capacity = profile.partitionCount() * profile.maximumBooksPerPartition();
    if (eligible.size() > capacity) {
      throw new MarketReferenceValidationException(
          "eligible universe has %,d instruments but %d partitions x %d allows %,d"
              .formatted(
                  eligible.size(),
                  profile.partitionCount(),
                  profile.maximumBooksPerPartition(),
                  capacity));
    }
    final Set<InstrumentRef> identities = new HashSet<>();
    for (ArtifactInstrument instrument : eligible) {
      if (!identities.add(instrument.instrument())) {
        throw new MarketReferenceValidationException(
            "eligible universe contains duplicate instruments");
      }
    }
  }

  private int leastLoadedPartition(int[] loads) {
    int selected = 0;
    for (int partition = 1; partition < loads.length; partition++) {
      if (loads[partition] < loads[selected]) {
        selected = partition;
      }
    }
    return selected;
  }
}
