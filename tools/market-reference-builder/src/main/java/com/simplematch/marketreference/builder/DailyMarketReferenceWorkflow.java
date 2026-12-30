package com.simplematch.marketreference.builder;

import com.simplematch.marketreference.ArtifactChecksum;
import com.simplematch.marketreference.ArtifactIdentity;
import com.simplematch.marketreference.ArtifactMetadata;
import com.simplematch.marketreference.ArtifactReleaseState;
import com.simplematch.marketreference.MarketReferenceArtifact;
import com.simplematch.marketreference.MarketReferenceArtifactCodec;
import com.simplematch.marketreference.MarketSnapshot;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.marketreference.StableRoutingAllocator;
import java.time.LocalDate;

/** Produces an independent, immutable FINAL for one trading day and topology. */
public final class DailyMarketReferenceWorkflow {
  private final MarketDataNormalizer normalizer;
  private final StableRoutingAllocator allocator;
  private final MarketReferenceArtifactCodec codec;

  /** Creates a daily builder with no historical routing or operator-approval input. */
  public DailyMarketReferenceWorkflow(MatchingTopologyProfile topology) {
    normalizer = new MarketDataNormalizer();
    allocator = new StableRoutingAllocator(topology);
    codec = new MarketReferenceArtifactCodec();
  }

  /** Generates exactly one day's routes from that day's source facts. */
  public FinalArtifact createFinal(
      MarketDataSources sources,
      LocalDate tradingDay) {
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
    codec.readFinal(bytes, tradingDay);
    final ArtifactIdentity identity = ArtifactIdentity.of(tradingDay, contentSha256);
    return new FinalArtifact(identity, bytes);
  }
}
