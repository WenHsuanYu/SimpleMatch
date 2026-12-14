package com.simplematch.marketreference.builder;

import com.simplematch.marketreference.ArtifactIdentity;
import java.util.Objects;

/** Fully validated final artifact ready for immutable same-day delivery. */
public final class FinalArtifact {
  private final ArtifactIdentity identity;
  private final byte[] artifactBytes;
  private final ArtifactDeliveryPlan deliveryPlan;

  /** Preserves the exact artifact bytes and the derived runtime identity. */
  public FinalArtifact(
      ArtifactIdentity identity,
      byte[] artifactBytes,
      ArtifactDeliveryPlan deliveryPlan) {
    this.identity = Objects.requireNonNull(identity, "final artifact identity is required");
    if (artifactBytes == null || artifactBytes.length == 0) {
      throw new MarketReferenceBuildException("final artifact bytes are required");
    }
    this.artifactBytes = artifactBytes.clone();
    this.deliveryPlan = Objects.requireNonNull(deliveryPlan, "final delivery plan is required");
  }

  /** Returns the immutable final artifact identity. */
  public ArtifactIdentity identity() {
    return identity;
  }

  /** Returns an isolated copy of the exact canonical final bytes. */
  public byte[] artifactBytes() {
    return artifactBytes.clone();
  }

  /** Returns the selected immutable deployment form. */
  public ArtifactDeliveryPlan deliveryPlan() {
    return deliveryPlan;
  }
}
