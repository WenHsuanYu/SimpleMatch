package com.simplematch.riskservice.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.simplematch.marketreference.MarketReferenceArtifactStartupValidator;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.marketreference.VerifiedMarketReferenceArtifact;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import org.springframework.core.io.Resource;
import org.springframework.core.io.ResourceLoader;

/**
 * Reads the exact mounted daily artifact bytes once and verifies their independently mounted hash.
 */
public final class DailyMarketReferenceArtifactLoader {
  private final ResourceLoader resourceLoader;
  private final MarketReferenceArtifactStartupValidator validator;

  /** Creates the loader over Spring resources and the canonical artifact validator. */
  public DailyMarketReferenceArtifactLoader(
      ResourceLoader resourceLoader, ObjectMapper objectMapper) {
    this.resourceLoader = Objects.requireNonNull(resourceLoader, "resourceLoader");
    this.validator =
        new MarketReferenceArtifactStartupValidator(Objects.requireNonNull(objectMapper));
  }

  /** Loads the Standard final artifact for callers that use the original API. */
  public VerifiedMarketReferenceArtifact load(MarketReferenceArtifactProperties properties) {
    return load(properties, MatchingTopologyProfile.STANDARD_15_150);
  }

  /** Loads and verifies the artifact against the explicitly selected deployment profile. */
  public VerifiedMarketReferenceArtifact load(
      MarketReferenceArtifactProperties properties, MatchingTopologyProfile topologyProfile) {
    Objects.requireNonNull(properties, "properties");
    Objects.requireNonNull(topologyProfile, "Matching topology profile is required");
    final Resource artifact = resourceLoader.getResource(properties.artifactLocation());
    final Resource checksum = resourceLoader.getResource(properties.checksumLocation());
    try {
      return validator.validate(
          readRequired(artifact, "market reference artifact"),
          new String(readRequired(checksum, "market reference checksum"), StandardCharsets.US_ASCII)
              .trim(),
          properties.tradingDay(),
          topologyProfile);
    } catch (IOException failure) {
      throw new IllegalStateException(
          "Cannot read the final market reference artifact or its checksum.", failure);
    }
  }

  private static byte[] readRequired(Resource resource, String name) throws IOException {
    if (!resource.exists()) {
      throw new IllegalStateException("Missing " + name + ": " + resource.getDescription());
    }
    try (InputStream stream = resource.getInputStream()) {
      return stream.readAllBytes();
    }
  }
}
