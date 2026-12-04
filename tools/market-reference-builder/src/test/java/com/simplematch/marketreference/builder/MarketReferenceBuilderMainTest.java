package com.simplematch.marketreference.builder;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.simplematch.marketreference.ArtifactChecksum;
import com.simplematch.marketreference.InstrumentEligibility;
import com.simplematch.marketreference.MarketReferenceArtifact;
import com.simplematch.marketreference.MarketReferenceArtifactCodec;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.stream.Collectors;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class MarketReferenceBuilderMainTest {
  private static final String APPROVED_STANDARD_SHA =
      "7c6f567d824706b706dae6d0121c4c73f8d290f83959e5c4922190df1c5eefdf";
  private static final Clock CLOCK =
      Clock.fixed(Instant.parse("2026-08-11T00:30:00Z"), ZoneOffset.UTC);

  @DisplayName("candidate CLI runs exclusively from an explicit offline source capture directory")
  @Test
  void writesPreliminaryCandidateFromSourceDirectory(@TempDir Path temporaryDirectory)
      throws IOException {
    final Path sourceDirectory = Files.createDirectory(temporaryDirectory.resolve("sources"));
    copyFixtures(sourceDirectory);
    final Path outputDirectory = temporaryDirectory.resolve("output");

    MarketReferenceBuilderMain.run(
        new String[] {
          "candidate",
          "--trading-day",
          "2026-08-11",
          "--source-dir",
          sourceDirectory.toString(),
          "--output-dir",
          outputDirectory.toString()
        },
        CLOCK);

    assertThat(
            outputDirectory
                .resolve("preliminary/2026-08-11/preliminary_market_reference_candidate.json"))
        .exists();
    assertThat(outputDirectory.resolve("2026-08-11/market_reference.json")).doesNotExist();
  }

  @DisplayName("CLI refuses ambiguous live and directory source selection")
  @Test
  void rejectsBothSourceModes(@TempDir Path temporaryDirectory) {
    assertThatThrownBy(
            () ->
                MarketReferenceBuilderMain.run(
                    new String[] {
                      "candidate",
                      "--trading-day",
                      "2026-08-11",
                      "--source-dir",
                      temporaryDirectory.toString(),
                      "--fetch-live",
                      "--output-dir",
                      temporaryDirectory.resolve("output").toString()
                    },
                    CLOCK))
        .isInstanceOf(MarketReferenceBuildException.class)
        .hasMessageContaining("exactly one");
  }

  @DisplayName("a later Local trading day requires the prior approved Local routing policy")
  @Test
  void requiresPreviousLocalPolicyForLaterTradingDay(@TempDir Path temporaryDirectory) {
    final Path standard =
        Path.of("config/market-reference/approved/2026-08-17/market_reference.json");
    assertThatThrownBy(
            () ->
                MarketReferenceBuilderMain.run(
                    new String[] {
                      "derive-local",
                      "--trading-day", "2026-08-18",
                      "--source-artifact", standard.toString(),
                      "--expected-parent-sha256", APPROVED_STANDARD_SHA,
                      "--output-dir", temporaryDirectory.toString()
                    },
                    CLOCK))
        .isInstanceOf(MarketReferenceBuildException.class)
        .hasMessageContaining("--previous-artifact");
  }

  @DisplayName("a previous Local policy requires its independently approved checksum")
  @Test
  void requiresIndependentPreviousLocalChecksum(@TempDir Path temporaryDirectory) {
    final Path standard =
        Path.of("config/market-reference/approved/2026-08-17/market_reference.json");
    assertThatThrownBy(
            () ->
                MarketReferenceBuilderMain.run(
                    new String[] {
                      "derive-local",
                      "--trading-day", "2026-08-18",
                      "--source-artifact", standard.toString(),
                      "--expected-parent-sha256", APPROVED_STANDARD_SHA,
                      "--previous-artifact", temporaryDirectory.resolve("prior.json").toString(),
                      "--output-dir", temporaryDirectory.resolve("review").toString()
                    },
                    CLOCK))
        .isInstanceOf(MarketReferenceBuildException.class)
        .hasMessageContaining("--expected-previous-sha256");
  }

  @DisplayName("Local approval-only checksum options cannot silently affect Standard builds")
  @Test
  void rejectsApprovalOnlyOptionsOnStandardCommands(@TempDir Path temporaryDirectory)
      throws IOException {
    final Path sourceDirectory = Files.createDirectory(temporaryDirectory.resolve("sources"));
    copyFixtures(sourceDirectory);
    assertThatThrownBy(
            () ->
                MarketReferenceBuilderMain.run(
                    new String[] {
                      "candidate",
                      "--trading-day", "2026-08-11",
                      "--source-dir", sourceDirectory.toString(),
                      "--output-dir", temporaryDirectory.resolve("output").toString(),
                      "--expected-sha256", "a".repeat(64)
                    },
                    CLOCK))
        .isInstanceOf(MarketReferenceBuildException.class)
        .hasMessageContaining("only");
  }

  @DisplayName("a self-consistent but unapproved replacement Standard source is rejected")
  @Test
  void rejectsAnUntrustedParentEvenWithMatchingSidecars(@TempDir Path temporaryDirectory)
      throws IOException {
    final Path standard =
        Path.of("config/market-reference/approved/2026-08-17/market_reference.json");
    final Path altered = Files.createDirectory(temporaryDirectory.resolve("altered-standard"));
    final String original = Files.readString(standard, StandardCharsets.UTF_8);
    final String changed = original.replaceFirst("\"partitionId\":0", "\"partitionId\":1");
    assertThat(changed).isNotEqualTo(original);
    final byte[] changedBytes = changed.getBytes(StandardCharsets.UTF_8);
    final String changedSha = ArtifactChecksum.sha256(changedBytes);
    final Path alteredArtifact = altered.resolve("market_reference.json");
    Files.write(alteredArtifact, changedBytes);
    Files.writeString(altered.resolve("market_reference.sha256"), changedSha);
    Files.writeString(
        altered.resolve("approval-report.json"),
        "{\"artifactIdentity\":\"2026-08-17:"
            + changedSha
            + "\",\"contentSha256\":\""
            + changedSha
            + "\",\"approvedBy\":\"untrusted\"}");

    assertThatThrownBy(
            () ->
                MarketReferenceBuilderMain.run(
                    new String[] {
                      "derive-local",
                      "--trading-day", "2026-08-17",
                      "--source-artifact", alteredArtifact.toString(),
                      "--expected-parent-sha256", APPROVED_STANDARD_SHA,
                      "--output-dir", temporaryDirectory.resolve("review").toString()
                    },
                    CLOCK))
        .isInstanceOf(MarketReferenceBuildException.class)
        .hasMessageContaining("independently expected SHA-256");
  }

  @DisplayName(
      "Local derivation retains approved facts and emits an unapproved five-way review artifact")
  @Test
  void derivesLocalArtifactFromApprovedStandardBytes(@TempDir Path temporaryDirectory)
      throws IOException {
    final Path sourceDirectory =
        Path.of("config/market-reference/approved/2026-08-17");
    final Path source = sourceDirectory.resolve("market_reference.json");
    final byte[] sourceBytes = Files.readAllBytes(source);
    final String parentSha =
        Files.readString(sourceDirectory.resolve("market_reference.sha256")).trim();
    assertThat(parentSha).isEqualTo(APPROVED_STANDARD_SHA);
    final Path output = temporaryDirectory.resolve("local-review");

    MarketReferenceBuilderMain.run(
        new String[] {
          "derive-local",
          "--trading-day", "2026-08-17",
          "--source-artifact", source.toString(),
          "--expected-parent-sha256", APPROVED_STANDARD_SHA,
          "--output-dir", output.toString()
        },
        CLOCK);

    final Path review = output.resolve("2026-08-17");
    final byte[] localBytes = Files.readAllBytes(review.resolve("market_reference.json"));
    final String localSha = Files.readString(review.resolve("market_reference.sha256")).trim();
    final MarketReferenceArtifactCodec codec = new MarketReferenceArtifactCodec(new ObjectMapper());
    final MarketReferenceArtifact parent =
        codec.readVerified(sourceBytes, parentSha, java.time.LocalDate.of(2026, 8, 17));
    final MarketReferenceArtifact local =
        codec.readVerified(localBytes, localSha, java.time.LocalDate.of(2026, 8, 17));
    final Map<Integer, Long> loads =
        local.routingPolicy().assignments().stream()
            .collect(
                Collectors.groupingBy(
                    assignment -> assignment.partitionId(), Collectors.counting()));

    assertThat(sourceBytes).isEqualTo(Files.readAllBytes(source));
    assertThat(ArtifactChecksum.sha256(sourceBytes)).isEqualTo(parentSha);
    assertThat(local.metadata()).isEqualTo(parent.metadata());
    assertThat(local.marketSnapshot()).isEqualTo(parent.marketSnapshot());
    assertThat(local.marketRules()).isEqualTo(parent.marketRules());
    assertThat(local.marketSnapshot().instruments()).hasSize(1_985);
    assertThat(local.marketSnapshot().instruments().stream()
            .filter(item -> item.eligibility() == InstrumentEligibility.ELIGIBLE))
        .hasSize(1_929);
    assertThat(local.routingPolicy().assignments()).hasSize(1_929);
    assertThat(local.routingPolicy().partitionCount()).isEqualTo(5);
    assertThat(local.routingPolicy().maximumInstrumentsPerPartition()).isEqualTo(400);
    assertThat(loads).containsExactlyInAnyOrderEntriesOf(
        Map.of(0, 386L, 1, 386L, 2, 386L, 3, 386L, 4, 385L));
    assertThat(codec.write(local)).isEqualTo(localBytes);
    assertThat(ArtifactChecksum.sha256(localBytes)).isEqualTo(localSha);
    assertThat(Files.readString(review.resolve("derivation-review.json")))
        .contains(parentSha, localSha, "PENDING_OPERATOR_APPROVAL");
    assertThat(review.resolve("approval-report.json")).doesNotExist();
    assertThat(review.resolve("delivery")).doesNotExist();
    assertThat(sourceDirectory.resolve("market_reference.json")).exists();

    final Path approvedRoot = temporaryDirectory.resolve("approved");
    assertThatThrownBy(
            () ->
                MarketReferenceBuilderMain.run(
                    new String[] {
                      "approve-local",
                      "--trading-day", "2026-08-17",
                      "--source-artifact", source.toString(),
                      "--expected-parent-sha256", APPROVED_STANDARD_SHA,
                      "--review-dir", review.toString(),
                      "--expected-sha256", localSha,
                      "--approved-root", approvedRoot.toString()
                    },
                    CLOCK))
        .isInstanceOf(MarketReferenceBuildException.class)
        .hasMessageContaining("approved-by");

    final String[] approvalCommand = {
      "approve-local",
      "--trading-day", "2026-08-17",
      "--source-artifact", source.toString(),
      "--expected-parent-sha256", APPROVED_STANDARD_SHA,
      "--review-dir", review.toString(),
      "--expected-sha256", localSha,
      "--approved-root", approvedRoot.toString(),
      "--approved-by", "independent-local-operator"
    };
    MarketReferenceBuilderMain.run(
        approvalCommand, Clock.fixed(Instant.parse("2026-08-18T00:00:00Z"), ZoneOffset.UTC));
    final Path approvedLocal = approvedRoot.resolve("local/2026-08-17");
    assertThat(Files.readAllBytes(approvedLocal.resolve("market_reference.json")))
        .isEqualTo(localBytes);
    assertThat(Files.readString(approvedLocal.resolve("approval-report.json")))
        .contains("independent-local-operator", localSha);
    assertThat(Files.readString(approvedLocal.resolve("derivation-review.json")))
        .contains(parentSha, "\"APPROVED\"");
    assertThat(approvedLocal.resolve("delivery/manifest.yaml")).exists();
    assertThat(approvedRoot.resolve("2026-08-17")).doesNotExist();
    assertThatThrownBy(
            () ->
                MarketReferenceBuilderMain.run(
                    approvalCommand,
                    Clock.fixed(Instant.parse("2026-08-18T00:00:00Z"), ZoneOffset.UTC)))
        .isInstanceOf(MarketReferenceBuildException.class)
        .hasMessageContaining("already exists");
  }

  private void copyFixtures(Path sourceDirectory) throws IOException {
    for (OfficialSourceType sourceType : OfficialSourceType.values()) {
      final String resourceName = "/official-sources/" + sourceType.fixtureFileName();
      try (InputStream input = getClass().getResourceAsStream(resourceName)) {
        if (input == null) {
          throw new IOException("missing fixture resource: " + resourceName);
        }
        Files.write(sourceDirectory.resolve(sourceType.fixtureFileName()), input.readAllBytes());
      }
    }
  }
}
