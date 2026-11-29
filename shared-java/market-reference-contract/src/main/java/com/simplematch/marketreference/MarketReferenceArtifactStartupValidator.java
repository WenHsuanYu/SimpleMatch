package com.simplematch.marketreference;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.LocalDate;
import java.util.Objects;

/** Verifies externally supplied artifact bytes before a Risk or Matching startup consumes them. */
public final class MarketReferenceArtifactStartupValidator {
  private final MarketReferenceArtifactCodec codec;

  /** Creates a startup validator with a caller-controlled JSON implementation. */
  public MarketReferenceArtifactStartupValidator(ObjectMapper objectMapper) {
    this.codec = new MarketReferenceArtifactCodec(objectMapper);
  }

  /**
   * Checks the external checksum before parsing and returns the final artifact with its identity.
   *
   * @param artifactBytes exact mounted {@code market_reference.json} bytes
   * @param externalChecksum separately mounted lowercase SHA-256 checksum
   * @param expectedTradingDay configured Asia/Taipei trading day
   * @return validated startup artifact and immutable identity
   */
  public VerifiedMarketReferenceArtifact validate(
      byte[] artifactBytes, String externalChecksum, LocalDate expectedTradingDay) {
    return validate(
        artifactBytes,
        externalChecksum,
        expectedTradingDay,
        MatchingTopologyProfile.STANDARD_15_150);
  }

  /**
   * Verifies an immutable final artifact against the explicitly selected Matching topology.
   *
   * @param artifactBytes exact mounted artifact bytes
   * @param externalChecksum separately mounted lowercase SHA-256 checksum
   * @param expectedTradingDay expected trading day
   * @param profile immutable deployment topology requirement
   * @return verified artifact with its external identity
   */
  public VerifiedMarketReferenceArtifact validate(
      byte[] artifactBytes,
      String externalChecksum,
      LocalDate expectedTradingDay,
      MatchingTopologyProfile profile) {
    final MarketReferenceArtifact artifact =
        codec.readVerified(
            artifactBytes,
            externalChecksum,
            Objects.requireNonNull(expectedTradingDay, "expected trading day is required"));
    Objects.requireNonNull(profile, "Matching topology profile is required")
        .requireRoutingPolicy(artifact.routingPolicy());
    return new VerifiedMarketReferenceArtifact(
        artifact, ArtifactIdentity.of(artifact.metadata().tradingDay(), externalChecksum));
  }
}
