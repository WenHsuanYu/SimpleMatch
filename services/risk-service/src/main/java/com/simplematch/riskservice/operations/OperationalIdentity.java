package com.simplematch.riskservice.operations;

import java.util.Objects;
import java.util.regex.Pattern;

/** Risk-owned verified daily identity exposed to operational coordination. */
public record OperationalIdentity(
    String tradingSessionId,
    ArtifactDescriptor artifact,
    int commandSchemaVersion,
    int eventSchemaVersion,
    String matchingAlgorithmVersion,
    String matchingImageIdentity) {
  private static final Pattern SHA256 = Pattern.compile("[0-9a-f]{64}");

  /** Rejects any identity that cannot be safely compared across live components. */
  public OperationalIdentity {
    tradingSessionId = required(tradingSessionId, "tradingSessionId");
    Objects.requireNonNull(artifact, "artifact");
    if (commandSchemaVersion <= 0 || eventSchemaVersion <= 0) {
      throw new IllegalArgumentException("schema versions must be positive");
    }
    matchingAlgorithmVersion = required(matchingAlgorithmVersion, "matchingAlgorithmVersion");
    matchingImageIdentity = required(matchingImageIdentity, "matchingImageIdentity");
    if (!matchingImageIdentity.startsWith("sha256:")
        || !SHA256.matcher(matchingImageIdentity.substring(7)).matches()) {
      throw new IllegalArgumentException(
          "matchingImageIdentity must start with sha256: and contain 64 lowercase hex digits.");
    }
  }

  /** Verified daily artifact identifier and canonical SHA-256 content digest. */
  public record ArtifactDescriptor(String id, String contentSha256) {
    /** Rejects blank artifact IDs and non-canonical SHA-256 digests. */
    public ArtifactDescriptor {
      id = required(id, "artifactId");
      contentSha256 = requiredSha256(contentSha256, "artifactContentSha256");
    }
  }

  private static String required(String value, String name) {
    if (value == null || value.isBlank()) {
      throw new IllegalArgumentException(name + " must not be blank");
    }
    return value;
  }

  private static String requiredSha256(String value, String name) {
    final String requiredValue = required(value, name);
    if (!SHA256.matcher(requiredValue).matches()) {
      throw new IllegalArgumentException(name + " must be canonical SHA-256");
    }
    return requiredValue;
  }
}
