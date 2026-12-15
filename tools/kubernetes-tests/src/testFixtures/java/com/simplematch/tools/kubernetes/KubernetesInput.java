package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.simplematch.marketreference.MarketReferenceArtifactStartupValidator;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.marketreference.VerifiedMarketReferenceArtifact;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.Arrays;

/** Validates the explicitly selected approved delivery before an environment is mutated. */
final class KubernetesInput {
  private final VerifiedMarketReferenceArtifact artifact;
  private final byte[] artifactBytes;

  private KubernetesInput(VerifiedMarketReferenceArtifact artifact,
      byte[] artifactBytes) {
    this.artifact = artifact;
    this.artifactBytes = artifactBytes.clone();
  }

  static KubernetesInput load(Path deliveryManifest, LocalDate day) throws IOException {
    return load(deliveryManifest, day, MatchingTopologyProfile.LOCAL_5_400);
  }

  static KubernetesInput load(Path deliveryManifest, LocalDate day,
      MatchingTopologyProfile profile) throws IOException {
    if (!"market_reference.json".equals(deliveryManifest.getFileName().toString())) {
      throw new IllegalArgumentException("OCI delivery requires the approved raw artifact");
    }
    return loadArtifact(deliveryManifest, day, profile);
  }

  private static KubernetesInput loadArtifact(Path selected, LocalDate day,
      MatchingTopologyProfile profile) throws IOException {
    final byte[] bytes = Files.readAllBytes(selected);
    final byte[] checksumBytes;
    try (var input = Files.newInputStream(selected.resolveSibling("market_reference.sha256"))) {
      checksumBytes = input.readNBytes(67);
    }
    if (checksumBytes.length > 66) {
      throw new IllegalArgumentException("Artifact checksum file is too large");
    }
    final String checksum = new String(checksumBytes, StandardCharsets.US_ASCII);
    if (!checksum.matches("[0-9a-f]{64}(?:\\r?\\n)?")) {
      throw new IllegalArgumentException("Artifact checksum file has invalid content");
    }
    final var verified = new MarketReferenceArtifactStartupValidator(new ObjectMapper())
        .validate(bytes, checksum.trim(), day, profile);
    final String content = new String(bytes, StandardCharsets.UTF_8);
    if (!Arrays.equals(bytes, content.getBytes(StandardCharsets.UTF_8))) {
      throw new IllegalArgumentException("Artifact is not exact UTF-8 content");
    }
    return new KubernetesInput(verified, bytes);
  }

  byte[] artifactBytes() {
    return artifactBytes.clone();
  }

  VerifiedMarketReferenceArtifact artifact() {
    return artifact;
  }
}
