package com.simplematch.marketdataprojection.unified.source;

import com.simplematch.contracts.matching.runtime.v1.ArtifactIdentity;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.MatchingEvent;
import java.util.Objects;

/** A five-partition initial Open Barrier proof that fences all later Matching Event identities. */
public final class VerifiedUnifiedSourceBoundary {
  private static final int PARTITION_COUNT = 5;

  private final String tradingSessionId;
  private final ArtifactIdentity artifactIdentity;
  private final String routingAlgorithmVersion;
  private final String matchingImageDigest;

  VerifiedUnifiedSourceBoundary(
      String tradingSessionId,
      ArtifactIdentity artifactIdentity,
      String routingAlgorithmVersion,
      String matchingImageDigest) {
    this.tradingSessionId = Objects.requireNonNull(tradingSessionId, "tradingSessionId");
    this.artifactIdentity = Objects.requireNonNull(artifactIdentity, "artifactIdentity");
    this.routingAlgorithmVersion =
        Objects.requireNonNull(routingAlgorithmVersion, "routingAlgorithmVersion");
    this.matchingImageDigest = Objects.requireNonNull(matchingImageDigest, "matchingImageDigest");
  }

  /** Identifies the single retained trading session proven by the five Open Barriers. */
  public String tradingSessionId() {
    return tradingSessionId;
  }

  /** Returns the immutable artifact identity pinned by the initial Open Barriers. */
  public ArtifactIdentity artifactIdentity() {
    return artifactIdentity.toBuilder().build();
  }

  /** Returns the shared routing algorithm that every source event must use. */
  public String routingAlgorithmVersion() {
    return routingAlgorithmVersion;
  }

  /** Returns the pinned Native Matching image digest observed in the Open Barriers. */
  public String matchingImageDigest() {
    return matchingImageDigest;
  }

  /**
   * Rejects any source event whose partition, session, market reference or route differs from
   * the independently proven retained initial boundary.
   *
   * @param envelope structurally validated raw Matching Event and its retained wire identity
   */
  public void requireEvent(FinalMatchingEventEnvelope envelope) {
    final MatchingEvent event = Objects.requireNonNull(envelope, "envelope").event();
    requirePartition(event.getPartitionId());
    if (!tradingSessionId.equals(event.getTradingSessionId())) {
      throw new IllegalStateException("Matching Event trading session differs from Open Barrier");
    }
    if (!artifactIdentity.equals(event.getArtifactIdentity())) {
      throw new IllegalStateException("Matching Event artifact differs from Open Barrier");
    }
    if (!routingAlgorithmVersion.equals(event.getRoutingAlgorithmVersion())) {
      throw new IllegalStateException("Matching Event routing differs from Open Barrier");
    }
  }

  private static void requirePartition(int partition) {
    if (partition < 0 || partition >= PARTITION_COUNT) {
      throw new IllegalStateException(
          "Matching Event partition is outside the Local source boundary");
    }
  }
}
