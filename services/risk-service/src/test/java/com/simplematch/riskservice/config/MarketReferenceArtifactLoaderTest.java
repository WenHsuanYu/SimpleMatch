package com.simplematch.riskservice.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.marketreference.MarketReferenceValidationException;
import com.simplematch.marketreference.MatchingTopologyProfile;
import java.time.LocalDate;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.DefaultResourceLoader;

/**
 * Tests the single startup read that turns the mounted artifact into the Risk routing authority.
 */
class MarketReferenceArtifactLoaderTest {
  private static final String ARTIFACT = "classpath:/market-reference/market_reference_local.json";
  private static final String MATCHING_IMAGE =
      "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

  @DisplayName("loads one final artifact and exposes its immutable identity")
  @Test
  void loadsFinalArtifactOnce() {
    final MarketReferenceArtifactLoader loader =
        new MarketReferenceArtifactLoader(new DefaultResourceLoader());

    final var verified =
        loader.load(
            new MarketReferenceArtifactProperties(
                ARTIFACT, LocalDate.of(2026, 8, 11), MATCHING_IMAGE));

    assertThat(verified.identity().tradingDay()).isEqualTo(LocalDate.of(2026, 8, 11));
    assertThat(verified.artifact().routingPolicy().partitionCount()).isEqualTo(5);
  }

  @DisplayName("does not start when a mounted artifact location is missing")
  @Test
  void failsClosedForMissingArtifact() {
    final MarketReferenceArtifactLoader loader =
        new MarketReferenceArtifactLoader(new DefaultResourceLoader());

    assertThatThrownBy(
            () ->
                loader.load(
                    new MarketReferenceArtifactProperties(
                        "classpath:/missing.json",
                        LocalDate.of(2026, 8, 11),
                        MATCHING_IMAGE)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("market reference artifact");
  }

  @DisplayName("tracked Standard fixture rejects selection of the Local topology")
  @Test
  void rejectsLocalTopologyForStandardArtifact() {
    final MarketReferenceArtifactLoader loader =
        new MarketReferenceArtifactLoader(new DefaultResourceLoader());
    final MarketReferenceArtifactProperties properties =
        new MarketReferenceArtifactProperties(
            "classpath:/market-reference/market_reference.json",
            LocalDate.of(2026, 8, 11), MATCHING_IMAGE);

    assertThatThrownBy(() -> loader.load(properties, MatchingTopologyProfile.FIVE_PARTITIONS))
        .isInstanceOf(MarketReferenceValidationException.class)
        .hasMessageContaining("incompatible topology");
  }
}
