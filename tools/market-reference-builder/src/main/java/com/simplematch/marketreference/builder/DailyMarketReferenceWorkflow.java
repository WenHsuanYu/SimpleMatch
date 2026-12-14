package com.simplematch.marketreference.builder;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.simplematch.marketreference.ArtifactChecksum;
import com.simplematch.marketreference.ArtifactIdentity;
import com.simplematch.marketreference.ArtifactMetadata;
import com.simplematch.marketreference.ArtifactReleaseState;
import com.simplematch.marketreference.MarketReferenceArtifact;
import com.simplematch.marketreference.MarketReferenceArtifactCodec;
import com.simplematch.marketreference.MarketSnapshot;
import com.simplematch.marketreference.StableRoutingAllocator;
import java.time.LocalDate;
import java.util.Objects;

/** Produces an independent, immutable Local 5/400 FINAL for one trading day. */
public final class DailyMarketReferenceWorkflow {
  private final OfficialMarketDataNormalizer normalizer;
  private final StableRoutingAllocator allocator;
  private final MarketReferenceArtifactCodec codec;
  private final ArtifactDeliveryPlanner deliveryPlanner;

  /** Creates a daily builder with no historical routing or operator-approval input. */
  public DailyMarketReferenceWorkflow(ObjectMapper objectMapper) {
    final ObjectMapper mapper = Objects.requireNonNull(objectMapper, "object mapper is required");
    normalizer = new OfficialMarketDataNormalizer(mapper);
    allocator = new StableRoutingAllocator();
    codec = new MarketReferenceArtifactCodec(mapper);
    deliveryPlanner = new ArtifactDeliveryPlanner();
  }

  /** Generates exactly one day's routes from that day's source facts. */
  public FinalArtifact createFinal(
      OfficialMarketDataSources sources,
      LocalDate tradingDay,
      String ociDataImageReference) {
    final var normalized =
        normalizer.normalize(sources, tradingDay);
    final var routing = allocator.allocate(normalized.instruments());
    final var artifact = new MarketReferenceArtifact(
        new ArtifactMetadata(
            1, ArtifactReleaseState.FINAL, tradingDay,
            routing.algorithmVersion(), normalized.sourceProvenance()),
        normalized.marketRules(),
        new MarketSnapshot(normalized.instruments()),
        routing);
    final byte[] bytes = codec.write(artifact);
    final String contentSha256 = ArtifactChecksum.sha256(bytes);
    codec.readVerified(bytes, contentSha256, tradingDay);
    final ArtifactIdentity identity = ArtifactIdentity.of(tradingDay, contentSha256);
    return new FinalArtifact(
        identity,
        bytes,
        deliveryPlanner.plan(identity, bytes, contentSha256, ociDataImageReference));
  }
}
