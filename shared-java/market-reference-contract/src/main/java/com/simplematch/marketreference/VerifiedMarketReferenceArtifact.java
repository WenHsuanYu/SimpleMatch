package com.simplematch.marketreference;

import java.util.Objects;

/** A validated final artifact paired with its raw content identity. */
public record VerifiedMarketReferenceArtifact(
    MarketReferenceArtifact artifact, ArtifactIdentity identity) {
  /** Requires the validated artifact and its content identity. */
  public VerifiedMarketReferenceArtifact {
    Objects.requireNonNull(artifact, "verified artifact is required");
    Objects.requireNonNull(identity, "verified artifact identity is required");
  }
}
