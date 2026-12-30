package com.simplematch.marketreference;

import java.time.LocalDate;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/** Validates the startup-safe Market Reference Artifact contract and topology. */
public final class MarketReferenceArtifactValidator {

  /** Validates structural consistency, rules, snapshot, and routing of an artifact. */
  public void validate(MarketReferenceArtifact artifact) {
    Objects.requireNonNull(artifact, "artifact is required");
    validateSourceProvenance(artifact.metadata());
    validateMarketRules(artifact.marketRules());
    validateSnapshot(artifact);
    if (!artifact.metadata().routingAlgorithmVersion()
        .equals(artifact.routingPolicy().algorithmVersion())) {
      throw new MarketReferenceValidationException(
          "artifact metadata and routing policy disagree on the routing algorithm version");
    }
    validateRouting(artifact);
  }

  /** Validates that an artifact is final and matches the expected trading day. */
  public void validateFinal(MarketReferenceArtifact artifact, LocalDate expectedTradingDay) {
    validate(artifact);
    if (artifact.metadata().releaseState() != ArtifactReleaseState.FINAL) {
      throw new MarketReferenceValidationException(
          "preliminary artifacts cannot be used at startup");
    }
    if (!artifact.metadata().tradingDay().equals(expectedTradingDay)) {
      throw new MarketReferenceValidationException(
          "artifact trading day does not match the expected day");
    }
  }

  /** Verifies startup artifact bytes against the default five-partition topology. */
  public VerifiedMarketReferenceArtifact verifyStartup(
      byte[] artifactBytes, LocalDate expectedTradingDay) {
    return verifyStartup(
        artifactBytes, expectedTradingDay, MatchingTopologyProfile.FIVE_PARTITIONS);
  }

  /** Verifies startup artifact bytes against the expected trading day and topology. */
  public VerifiedMarketReferenceArtifact verifyStartup(
      byte[] artifactBytes, LocalDate expectedTradingDay, MatchingTopologyProfile profile) {
    final MarketReferenceArtifact artifact =
        new MarketReferenceArtifactCodec()
            .readFinal(
                artifactBytes,
                Objects.requireNonNull(expectedTradingDay, "expected trading day is required"));
    Objects.requireNonNull(profile, "Matching topology profile is required")
        .requireRoutingPolicy(artifact.routingPolicy());
    return new VerifiedMarketReferenceArtifact(
        artifact,
        ArtifactIdentity.of(
            artifact.metadata().tradingDay(), ArtifactChecksum.sha256(artifactBytes)));
  }

  private static void validateSourceProvenance(ArtifactMetadata metadata) {
    final Set<String> sourceIds = new HashSet<>();
    for (SourceProvenance source : metadata.sourceProvenance()) {
      if (!sourceIds.add(source.sourceId())) {
        throw new MarketReferenceValidationException(
            "artifact contains duplicate source provenance");
      }
    }
  }

  private static void validateMarketRules(MarketRules marketRules) {
    final Set<String> tickTableIds = new HashSet<>();
    for (TickTableDefinition tickTable : marketRules.tickTables()) {
      if (!tickTableIds.add(tickTable.tickTableId())) {
        throw new MarketReferenceValidationException("artifact contains duplicate tick table ids");
      }
    }
    final Set<String> ruleIds = new HashSet<>();
    for (MarketRule rule : marketRules.rules()) {
      if (!ruleIds.add(rule.ruleId())) {
        throw new MarketReferenceValidationException("artifact contains duplicate market-rule ids");
      }
      if (!tickTableIds.contains(rule.tickTableId())) {
        throw new MarketReferenceValidationException(
            "market rule references an unknown tick table");
      }
    }
  }

  private static void validateSnapshot(MarketReferenceArtifact artifact) {
    final Set<String> symbols = new HashSet<>();
    final Set<String> ruleIds =
        artifact.marketRules().rules().stream()
            .map(MarketRule::ruleId)
            .collect(Collectors.toSet());
    for (ArtifactInstrument instrument : artifact.marketSnapshot().instruments()) {
      if (!symbols.add(instrument.instrument().symbol())) {
        throw new MarketReferenceValidationException(
            "artifact contains duplicate instrument symbols across its venues");
      }
      if (instrument.eligibility() == InstrumentEligibility.ELIGIBLE) {
        if (!ruleIds.contains(instrument.marketRuleId())) {
          throw new MarketReferenceValidationException(
              "eligible instrument references an unknown market rule");
        }
        if (artifact.metadata().releaseState() == ArtifactReleaseState.FINAL) {
          FinalArtifactPriceBand.from(instrument).validate();
        }
      }
    }
  }

  private static void validateRouting(MarketReferenceArtifact artifact) {
    final Map<InstrumentRef, ArtifactInstrument> instruments = new HashMap<>();
    for (ArtifactInstrument instrument : artifact.marketSnapshot().instruments()) {
      instruments.put(instrument.instrument(), instrument);
    }
    final int partitionCount = artifact.routingPolicy().partitionCount();
    final Set<InstrumentRef> routed = new HashSet<>();
    for (RoutingAssignment assignment : artifact.routingPolicy().assignments()) {
      if (assignment.partitionId() >= partitionCount) {
        throw new MarketReferenceValidationException(
            "routing assignment has an out-of-range partition");
      }
      final ArtifactInstrument instrument = instruments.get(assignment.instrument());
      if (instrument == null) {
        throw new MarketReferenceValidationException(
            "routing assignment refers to an unknown instrument");
      }
      if (instrument.eligibility() != InstrumentEligibility.ELIGIBLE) {
        throw new MarketReferenceValidationException(
            "unsupported instrument must not have a route");
      }
      if (!routed.add(assignment.instrument())) {
        throw new MarketReferenceValidationException("eligible instrument has duplicate routes");
      }
    }
    for (ArtifactInstrument instrument : instruments.values()) {
      if (instrument.eligibility() == InstrumentEligibility.ELIGIBLE
          && !routed.contains(instrument.instrument())) {
        throw new MarketReferenceValidationException("eligible instrument is missing a route");
      }
    }
  }
}
