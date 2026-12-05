package com.simplematch.riskservice.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.simplematch.marketreference.MarketReferenceValidationException;
import com.simplematch.marketreference.MatchingTopologyProfile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.DefaultResourceLoader;

/**
 * Tests the single startup read that turns mounted artifact files into the Risk routing authority.
 */
class DailyMarketReferenceArtifactLoaderTest {
  private static final String ARTIFACT = "classpath:/market-reference/market_reference_local.json";
  private static final String CHECKSUM =
      "classpath:/market-reference/market_reference_local.sha256";
  private static final String MATCHING_IMAGE =
      "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

  @DisplayName("loads one final artifact and exposes its immutable identity")
  @Test
  void loadsFinalArtifactOnce() {
    final DailyMarketReferenceArtifactLoader loader =
        new DailyMarketReferenceArtifactLoader(new DefaultResourceLoader(), new ObjectMapper());

    final var verified =
        loader.load(
            new MarketReferenceArtifactProperties(
                ARTIFACT, CHECKSUM, LocalDate.of(2026, 8, 11), MATCHING_IMAGE));

    assertThat(verified.identity().tradingDay()).isEqualTo(LocalDate.of(2026, 8, 11));
    assertThat(verified.artifact().routingPolicy().partitionCount()).isEqualTo(5);
  }

  @DisplayName("does not start when a mounted artifact location is missing")
  @Test
  void failsClosedForMissingArtifact() {
    final DailyMarketReferenceArtifactLoader loader =
        new DailyMarketReferenceArtifactLoader(new DefaultResourceLoader(), new ObjectMapper());

    assertThatThrownBy(
            () ->
                loader.load(
                    new MarketReferenceArtifactProperties(
                        "classpath:/missing.json",
                        CHECKSUM,
                        LocalDate.of(2026, 8, 11),
                        MATCHING_IMAGE)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("market reference artifact");
  }

  @DisplayName("loads the approved Local artifact only for the selected five-owner profile")
  @Test
  void requiresExplicitMatchingProfileForApprovedLocalArtifact() {
    final Path approved =
        Path.of("..", "..", "config", "market-reference", "approved", "local", "2026-08-17");
    Assumptions.assumeTrue(
        Files.isRegularFile(approved.resolve("market_reference.json"))
            && Files.isRegularFile(approved.resolve("market_reference.sha256"))
            && Files.isRegularFile(approved.resolve("approval-report.json")),
        "approved Local artifact is a separate untracked delivery input");
    final MarketReferenceArtifactProperties properties =
        new MarketReferenceArtifactProperties(
            approved.resolve("market_reference.json").toUri().toString(),
            approved.resolve("market_reference.sha256").toUri().toString(),
            LocalDate.of(2026, 8, 17),
            MATCHING_IMAGE);
    final DailyMarketReferenceArtifactLoader loader =
        new DailyMarketReferenceArtifactLoader(new DefaultResourceLoader(), new ObjectMapper());

    assertThat(
            loader
                .load(properties, MatchingTopologyProfile.LOCAL_5_400)
                .artifact()
                .routingPolicy()
                .partitionCount())
        .isEqualTo(5);
    assertThat(loader.load(properties).artifact().routingPolicy().partitionCount()).isEqualTo(5);
  }

  @DisplayName("tracked Standard fixture rejects selection of the Local topology")
  @Test
  void rejectsLocalTopologyForStandardArtifact() {
    final DailyMarketReferenceArtifactLoader loader =
        new DailyMarketReferenceArtifactLoader(new DefaultResourceLoader(), new ObjectMapper());
    final MarketReferenceArtifactProperties properties =
        new MarketReferenceArtifactProperties(
            "classpath:/market-reference/market_reference.json",
            "classpath:/market-reference/market_reference.sha256",
            LocalDate.of(2026, 8, 11), MATCHING_IMAGE);

    assertThatThrownBy(() -> loader.load(properties, MatchingTopologyProfile.LOCAL_5_400))
        .isInstanceOf(MarketReferenceValidationException.class)
        .hasMessageContaining("incompatible topology");
  }
}
