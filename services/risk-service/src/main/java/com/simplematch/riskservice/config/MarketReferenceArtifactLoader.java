package com.simplematch.riskservice.config;

import com.simplematch.marketreference.MarketReferenceArtifactValidator;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.marketreference.VerifiedMarketReferenceArtifact;
import java.io.IOException;
import java.io.InputStream;
import java.util.Objects;
import org.springframework.core.io.Resource;
import org.springframework.core.io.ResourceLoader;

/**
 * Reads the exact mounted daily artifact bytes once and validates their content.
 */
public final class MarketReferenceArtifactLoader {
  private final ResourceLoader resourceLoader;
  private final MarketReferenceArtifactValidator validator;

  /** Creates the loader over Spring resources and the canonical artifact validator. */
  public MarketReferenceArtifactLoader(
      ResourceLoader resourceLoader) {
    this.resourceLoader = Objects.requireNonNull(resourceLoader, "resourceLoader");
    this.validator = new MarketReferenceArtifactValidator();
  }

  /** Loads the current Local final artifact for callers of the original API. */
  public VerifiedMarketReferenceArtifact load(MarketReferenceArtifactProperties properties) {
    return load(properties, MatchingTopologyProfile.FIVE_PARTITIONS);
  }

  /** Loads and verifies the artifact against the explicitly selected deployment profile. */
  public VerifiedMarketReferenceArtifact load(
      MarketReferenceArtifactProperties properties, MatchingTopologyProfile topologyProfile) {
    Objects.requireNonNull(properties, "properties");
    Objects.requireNonNull(topologyProfile, "Matching topology profile is required");
    final Resource artifact = resourceLoader.getResource(properties.artifactLocation());
    try {
      return validator.verifyStartup(
          readRequired(artifact, "market reference artifact"),
          properties.tradingDay(),
          topologyProfile);
    } catch (IOException failure) {
      throw new IllegalStateException(
          "Cannot read the final market reference artifact.", failure);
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
