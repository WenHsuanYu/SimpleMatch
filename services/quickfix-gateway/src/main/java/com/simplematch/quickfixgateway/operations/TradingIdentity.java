package com.simplematch.quickfixgateway.operations;

/**
 * Immutable trading identity that Risk and Matching must agree on for a trading session.
 *
 * <p>It intentionally contains only domain strings and schema versions, never an infrastructure
 * client object or deployment-specific resource type. Kafka and critical-consumer observations
 * do not carry this identity.
 */
public record TradingIdentity(
    String tradingSessionId,
    ArtifactDescriptor artifact,
    SchemaVersions schemas,
    String matchingAlgorithmVersion,
    String matchingImageIdentity) {
  /** Validates the identity fields reported by an infrastructure adapter. */
  public TradingIdentity {
    tradingSessionId =
        OperationalStatusValidation.requiredText(tradingSessionId, "tradingSessionId");
    artifact = OperationalStatusValidation.required(artifact, "artifact");
    schemas = OperationalStatusValidation.required(schemas, "schemas");
    matchingAlgorithmVersion =
        OperationalStatusValidation.requiredText(
            matchingAlgorithmVersion, "matchingAlgorithmVersion");
    matchingImageIdentity =
        OperationalStatusValidation.requiredText(matchingImageIdentity, "matchingImageIdentity");
  }

  /** Identifies the approved market-reference artifact and its SHA-256 content digest. */
  public record ArtifactDescriptor(String id, String contentSha256) {
    /** Validates nonblank artifact identity and digest. */
    public ArtifactDescriptor {
      id = OperationalStatusValidation.requiredText(id, "artifact.id");
      contentSha256 =
          OperationalStatusValidation.requiredText(contentSha256, "artifact.contentSha256");
    }
  }

  /** Pairs the command and event wire schema versions agreed on for a trading session. */
  public record SchemaVersions(int commandSchemaVersion, int eventSchemaVersion) {
    /** Validates positive command and event schema versions. */
    public SchemaVersions {
      commandSchemaVersion =
          OperationalStatusValidation.positive(commandSchemaVersion, "commandSchemaVersion");
      eventSchemaVersion =
          OperationalStatusValidation.positive(eventSchemaVersion, "eventSchemaVersion");
    }
  }
}
