package com.simplematch.quickfixgateway.operations;

import java.util.Objects;

/** Source-owned Native queue facts; no Kafka offset is a substitute for these measurements. */
public record MatchingNativeCapacity(
    Ring inputRing,
    Ring outputRing,
    long pendingInputs,
    long pendingPublications,
    long pendingPublicationsCapacity) {
  /** Validates immutable counts and rejects impossible owner-reported capacity. */
  public MatchingNativeCapacity {
    Objects.requireNonNull(inputRing, "inputRing");
    Objects.requireNonNull(outputRing, "outputRing");
    if (pendingInputs < 0 || pendingPublications < 0) {
      throw new IllegalStateException("Negative Native pending metric");
    }
    if (pendingInputs > inputRing.capacity()) {
      throw new IllegalStateException("Invalid Native pending input capacity");
    }
    if (pendingPublicationsCapacity <= 0
        || pendingPublications > pendingPublicationsCapacity) {
      throw new IllegalStateException("Invalid Native pending publication capacity");
    }
  }

  /** Only physical exhaustion is authoritative without empirical watermark calibration. */
  public boolean hasHeadroom() {
    return inputRing.hasHeadroom() && outputRing.hasHeadroom()
        && pendingInputs < inputRing.capacity()
        && pendingPublications < pendingPublicationsCapacity;
  }

  /** One SPSC Ring dimension from a single Native owner status document. */
  public record Ring(long capacity, long occupancy, long highWatermark) {
    /** Rejects impossible samples without inferring capacity from Kafka offsets. */
    public Ring {
      if (capacity <= 0 || occupancy < 0 || occupancy > capacity
          || highWatermark < 0 || highWatermark > capacity) {
        throw new IllegalStateException("Invalid Native Ring capacity or occupancy");
      }
    }

    /** Whether the Ring has at least one available element slot. */
    public boolean hasHeadroom() {
      return occupancy < capacity;
    }
  }
}
