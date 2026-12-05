package com.simplematch.marketreference.builder;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.simplematch.marketreference.ArtifactChecksum;
import com.simplematch.marketreference.ArtifactIdentity;
import com.simplematch.marketreference.InstrumentEligibility;
import com.simplematch.marketreference.MarketReferenceArtifact;
import com.simplematch.marketreference.MarketReferenceArtifactCodec;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.marketreference.RoutingAllocationResult;
import com.simplematch.marketreference.StableRoutingAllocator;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.Map;
import java.util.Objects;

/**
 * Derives review-only Local routing bytes from an independently approved Standard artifact.
 *
 * <p>Derived bytes retain FINAL market facts but have no approval report or delivery manifest;
 * they must not be used for trading until independently approved.
 */
final class LocalArtifactDerivation {
  private static final LocalDate FIRST_LOCAL_DAY = LocalDate.of(2026, 8, 17);
  private static final String APPROVED_BASELINE_STANDARD_SHA256 =
      "7c6f567d824706b706dae6d0121c4c73f8d290f83959e5c4922190df1c5eefdf";

  private final ObjectMapper mapper;
  private final MarketReferenceArtifactCodec codec;

  LocalArtifactDerivation(ObjectMapper mapper) {
    this.mapper =
        Objects.requireNonNull(mapper, "object mapper is required")
            .copy()
            .enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS);
    codec = new MarketReferenceArtifactCodec(this.mapper);
  }

  void writeReview(
      Path standardArtifact,
      Path previousApprovedLocalArtifact,
      Path outputRoot,
      LocalDate tradingDay,
      String expectedParentSha256,
      String expectedPreviousSha256) {
    Objects.requireNonNull(outputRoot, "review output root is required");
    final DerivedArtifact derived =
        derive(
            standardArtifact,
            previousApprovedLocalArtifact,
            tradingDay,
            expectedParentSha256,
            expectedPreviousSha256);
    try {
      Files.createDirectories(outputRoot);
      final Path target = Files.createDirectory(outputRoot.resolve(tradingDay.toString()));
      Files.write(
          target.resolve("market_reference.json"),
          derived.bytes(),
          StandardOpenOption.CREATE_NEW);
      Files.writeString(
          target.resolve("market_reference.sha256"),
          derived.checksum() + '\n',
          StandardCharsets.US_ASCII,
          StandardOpenOption.CREATE_NEW);
      Files.write(
          target.resolve("derivation-review.json"),
          mapper.writeValueAsBytes(review(derived, "PENDING_OPERATOR_APPROVAL")),
          StandardOpenOption.CREATE_NEW);
    } catch (IOException exception) {
      throw new MarketReferenceBuildException(
          "failed to retain Local derivation review", exception);
    }
  }

  void approve(
      Path standardArtifact,
      Path previousApprovedLocalArtifact,
      LocalDate tradingDay,
      String expectedParentSha256,
      String expectedPreviousSha256,
      Approval approval) {
    Objects.requireNonNull(approval, "Local approval is required");
    final DerivedArtifact derived =
        derive(
            standardArtifact,
            previousApprovedLocalArtifact,
            tradingDay,
            expectedParentSha256,
            expectedPreviousSha256);
    if (!derived.checksum().equals(
        ArtifactChecksum.requireCanonical(approval.expectedSha256()))) {
      throw new MarketReferenceBuildException(
          "operator-approved checksum differs from the derived Local artifact");
    }
    verifyReview(derived, approval.reviewDirectory());
    final ArtifactIdentity identity = ArtifactIdentity.of(tradingDay, derived.checksum());
    final ArtifactDeliveryPlan deliveryPlan =
        new ArtifactDeliveryPlanner()
            .plan(
                identity, derived.bytes(), derived.checksum(), approval.ociDataImageReference());
    final ArtifactReviewSummary summary =
        new ArtifactReviewSummaryFactory()
            .create(
                derived.result().artifact(),
                derived.standard().artifact(),
                derived.result().routingAllocation(),
                derived.bytes().length,
                derived.checksum(),
                deliveryPlan,
                "APPROVED_PARENT_ARTIFACT_VERIFIED");
    final MarketReferenceApprovalReport report =
        new MarketReferenceApprovalReport(
            1,
            identity,
            approval.operator(),
            derived.result().artifact().metadata().sourceProvenance(),
            summary);
    final FinalArtifact approved =
        new FinalArtifact(
            derived.result(), identity, derived.bytes(), deliveryPlan, report);
    try {
      new ApprovedArtifactStore(mapper)
          .writeApprovedLocal(
              approval.approvedRoot(),
              approved,
              mapper.writeValueAsBytes(review(derived, "APPROVED")));
    } catch (IOException exception) {
      throw new MarketReferenceBuildException(
          "failed to serialize approved Local derivation evidence", exception);
    }
  }

  private void verifyReview(DerivedArtifact derived, Path reviewDirectory) {
    Objects.requireNonNull(reviewDirectory, "Local review directory is required");
    try {
      final byte[] reviewedBytes =
          Files.readAllBytes(reviewDirectory.resolve("market_reference.json"));
      final String reviewedChecksum =
          Files.readString(
                  reviewDirectory.resolve("market_reference.sha256"),
                  StandardCharsets.US_ASCII)
              .trim();
      final JsonNode review =
          mapper.readTree(
              Files.readAllBytes(reviewDirectory.resolve("derivation-review.json")));
      if (!Arrays.equals(reviewedBytes, derived.bytes())
          || !derived.checksum().equals(reviewedChecksum)
          || !review.equals(mapper.valueToTree(review(derived, "PENDING_OPERATOR_APPROVAL")))) {
        throw new MarketReferenceBuildException(
            "reviewed Local candidate no longer matches the approved source derivation");
      }
    } catch (IOException exception) {
      throw new MarketReferenceBuildException(
          "failed to read Local derivation review", exception);
    }
  }

  private DerivedArtifact derive(
      Path standardArtifact,
      Path previousApprovedLocalArtifact,
      LocalDate tradingDay,
      String expectedParentSha256,
      String expectedPreviousSha256) {
    requirePreviousLocal(tradingDay, previousApprovedLocalArtifact);
    final String trustedParentChecksum = ArtifactChecksum.requireCanonical(expectedParentSha256);
    if (tradingDay.equals(FIRST_LOCAL_DAY)
        && !APPROVED_BASELINE_STANDARD_SHA256.equals(trustedParentChecksum)) {
      throw new MarketReferenceBuildException(
          "first Local artifact must derive from the pinned approved 2026-08-17 Standard source");
    }
    final ApprovedArtifact standard = readApproved(standardArtifact, trustedParentChecksum);
    // The approved Standard artifact is immutable historical input, not a runtime profile.
    final var parentPolicy = standard.artifact().routingPolicy();
    if (parentPolicy.partitionCount() != 15
        || parentPolicy.maximumInstrumentsPerPartition() != 150) {
      throw new MarketReferenceBuildException(
          "approved historical Standard parent has an unexpected routing policy");
    }
    if (!standard.artifact().metadata().tradingDay().equals(tradingDay)) {
      throw new MarketReferenceBuildException(
          "Standard source trading day does not match request");
    }
    final ApprovedArtifact previousLocal =
        previousLocalPolicy(previousApprovedLocalArtifact, tradingDay, expectedPreviousSha256);
    final var previousPolicy =
        previousLocal == null ? null : previousLocal.artifact().routingPolicy();
    final MarketReferenceArtifact source = standard.artifact();
    final RoutingAllocationResult allocation =
        new StableRoutingAllocator(MatchingTopologyProfile.LOCAL_5_400)
            .allocate(source.marketSnapshot().instruments(), previousPolicy);
    final MarketReferenceArtifact artifact =
        new MarketReferenceArtifact(
            source.metadata(),
            source.marketRules(),
            source.marketSnapshot(),
            allocation.routingPolicy());
    final ArtifactBuildResult result =
        new ArtifactBuildResult(artifact, allocation);
    final byte[] bytes = codec.write(result.artifact());
    final String checksum = ArtifactChecksum.sha256(bytes);
    codec.readVerified(bytes, checksum, tradingDay);
    return new DerivedArtifact(
        standard,
        previousLocal == null ? null : previousLocal.identity(),
        result,
        bytes,
        checksum,
        ArtifactIdentity.of(tradingDay, checksum).value());
  }

  private void requirePreviousLocal(LocalDate tradingDay, Path previousLocalArtifact) {
    Objects.requireNonNull(tradingDay, "Local trading day is required");
    if (tradingDay.isBefore(FIRST_LOCAL_DAY)) {
      throw new MarketReferenceBuildException(
          "Local profile starts with the approved 2026-08-17 baseline");
    }
    if (tradingDay.isAfter(FIRST_LOCAL_DAY) && previousLocalArtifact == null) {
      throw new MarketReferenceBuildException(
          "later Local trading days require --previous-artifact for retained routes");
    }
    if (tradingDay.equals(FIRST_LOCAL_DAY) && previousLocalArtifact != null) {
      throw new MarketReferenceBuildException(
          "the Local baseline must not inherit routes from another policy");
    }
  }

  private DerivationReview review(DerivedArtifact derived, String approvalStatus) {
    final MarketReferenceArtifact artifact = derived.result().artifact();
    final int eligible =
        (int)
            artifact.marketSnapshot().instruments().stream()
                .filter(instrument -> instrument.eligibility() == InstrumentEligibility.ELIGIBLE)
                .count();
    return new DerivationReview(
        approvalStatus,
        derived.standard().identity(),
        derived.previousLocalIdentity(),
        derived.identity(),
        artifact.routingPolicy().algorithmVersion(),
        artifact.marketSnapshot().instruments().size(),
        eligible,
        derived.result().routingAllocation().partitionLoads());
  }

  private ApprovedArtifact previousLocalPolicy(
      Path previousApprovedLocalArtifact,
      LocalDate tradingDay,
      String expectedPreviousSha256) {
    if (previousApprovedLocalArtifact == null) {
      return null;
    }
    final ApprovedArtifact previous =
        readApproved(previousApprovedLocalArtifact, expectedPreviousSha256);
    MatchingTopologyProfile.LOCAL_5_400.requireRoutingPolicy(
        previous.artifact().routingPolicy());
    if (!previous.artifact().metadata().tradingDay().isBefore(tradingDay)) {
      throw new MarketReferenceBuildException(
          "previous approved Local artifact must precede the target trading day");
    }
    return previous;
  }

  private ApprovedArtifact readApproved(Path artifactPath, String expectedSha256) {
    Objects.requireNonNull(artifactPath, "approved artifact path is required");
    final String trustedSha256 = ArtifactChecksum.requireCanonical(expectedSha256);
    try {
      final byte[] bytes = Files.readAllBytes(artifactPath);
      final String checksum =
          Files.readString(artifactPath.resolveSibling("market_reference.sha256"),
                  StandardCharsets.US_ASCII)
              .trim();
      if (!trustedSha256.equals(checksum)) {
        throw new MarketReferenceBuildException(
            "approved artifact does not match independently expected SHA-256");
      }
      final MarketReferenceArtifact artifact = codec.read(bytes);
      codec.readVerified(bytes, checksum, artifact.metadata().tradingDay());
      final String identity =
          ArtifactIdentity.of(artifact.metadata().tradingDay(), checksum).value();
      final JsonNode report =
          mapper.readTree(Files.readAllBytes(
              artifactPath.resolveSibling("approval-report.json")));
      if (!identity.equals(report.path("artifactIdentity").asText())
          || !checksum.equals(report.path("contentSha256").asText())
          || report.path("approvedBy").asText().isBlank()) {
        throw new MarketReferenceBuildException(
            "approved artifact identity or operator evidence is inconsistent");
      }
      return new ApprovedArtifact(artifact, identity);
    } catch (IOException exception) {
      throw new MarketReferenceBuildException(
          "The artifact builder could not read the approved source artifact", exception);
    }
  }

  private record ApprovedArtifact(MarketReferenceArtifact artifact, String identity) {}

  private static final class DerivedArtifact {
    private final ApprovedArtifact standard;
    private final String previousLocalIdentity;
    private final ArtifactBuildResult result;
    private final byte[] bytes;
    private final String checksum;
    private final String identity;

    private DerivedArtifact(
        ApprovedArtifact standard,
        String previousLocalIdentity,
        ArtifactBuildResult result,
        byte[] bytes,
        String checksum,
        String identity) {
      this.standard = standard;
      this.previousLocalIdentity = previousLocalIdentity;
      this.result = result;
      this.bytes = bytes.clone();
      this.checksum = checksum;
      this.identity = identity;
    }

    ApprovedArtifact standard() {
      return standard;
    }

    String previousLocalIdentity() {
      return previousLocalIdentity;
    }

    ArtifactBuildResult result() {
      return result;
    }

    byte[] bytes() {
      return bytes.clone();
    }

    String checksum() {
      return checksum;
    }

    String identity() {
      return identity;
    }
  }

  record Approval(
      Path reviewDirectory,
      Path approvedRoot,
      String expectedSha256,
      OperatorApproval operator,
      String ociDataImageReference) {
    Approval {
      Objects.requireNonNull(reviewDirectory, "Local review directory is required");
      Objects.requireNonNull(approvedRoot, "Local approved root is required");
      Objects.requireNonNull(operator, "operator approval is required");
    }
  }

  private record DerivationReview(
      String approvalStatus,
      String parentArtifactIdentity,
      String previousLocalArtifactIdentity,
      String localArtifactIdentity,
      String routingAlgorithmVersion,
      int snapshotInstrumentCount,
      int eligibleInstrumentCount,
      Map<Integer, Integer> partitionLoads) {
    private DerivationReview {
      partitionLoads = Map.copyOf(partitionLoads);
    }
  }
}
