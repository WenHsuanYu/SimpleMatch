package com.simplematch.marketreference.builder;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.marketreference.ArtifactReleaseState;
import com.simplematch.marketreference.MarketReferenceArtifactValidator;
import com.simplematch.marketreference.MarketReferenceValidationException;
import com.simplematch.marketreference.MatchingTopologyProfile;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class SingleDailyArtifactTest {
  private static final Clock FIXTURE_CLOCK =
      Clock.fixed(Instant.parse("2026-08-11T00:30:00Z"), ZoneOffset.UTC);

  @ParameterizedTest
  @ValueSource(ints = {5, 15})
  void createsOneArtifactForSelectedTopology(int count, @TempDir Path root)
      throws IOException {
    final Path sources = Files.createDirectory(root.resolve("sources"));
    copyOfficialSources(sources);
    final Path outputRoot = root.resolve("approved/local");
    final String[] command = {
      "build", "--trading-day", "2026-08-11", "--partition-count", Integer.toString(count),
      "--source-dir", sources.toString(),
      "--output-root", outputRoot.toString()
    };

    MarketReferenceBuilderMain.run(command, FIXTURE_CLOCK);

    final Path day = outputRoot.resolve("2026-08-11");
    assertThat(outputRoot.resolve(".2026-08-11.staging")).doesNotExist();
    final byte[] bytes = Files.readAllBytes(day.resolve("market_reference.json"));
    assertThat(new String(bytes, StandardCharsets.UTF_8))
        .doesNotContain("maximumInstrumentsPerPartition");
    final var artifact =
        new MarketReferenceArtifactValidator()
            .verifyStartup(bytes, java.time.LocalDate.of(2026, 8, 11),
                MatchingTopologyProfile.fromPartitionCount(count)).artifact();
    assertThat(artifact.metadata().releaseState()).isEqualTo(ArtifactReleaseState.FINAL);
    assertThat(artifact.routingPolicy().partitionCount()).isEqualTo(count);
    assertThat(artifact.routingPolicy().assignments()).isNotEmpty();

    assertThatThrownBy(() -> MarketReferenceBuilderMain.run(command, FIXTURE_CLOCK))
        .isInstanceOf(MarketReferenceBuildException.class)
        .hasMessageContaining("already exists");
    assertThatThrownBy(() -> MarketReferenceBuilderMain.run(new String[] {
      "build", "--trading-day", "2026-08-11", "--partition-count", Integer.toString(count),
      "--source-dir", root.resolve("source-not-present").toString(),
      "--output-root", outputRoot.toString()
    }, FIXTURE_CLOCK))
        .isInstanceOf(MarketReferenceBuildException.class)
        .hasMessageContaining("already exists");
    assertThat(Files.readAllBytes(day.resolve("market_reference.json"))).isEqualTo(bytes);
  }

  @Test
  void refusesAmbiguousSourcesAndUnknownOptions(@TempDir Path root) {
    assertThatThrownBy(() -> MarketReferenceBuilderMain.run(new String[] {
      "build", "--trading-day", "2026-08-11", "--partition-count", "5", "--fetch-live",
      "--source-dir", root.toString(), "--output-root", root.resolve("output").toString()
    }, FIXTURE_CLOCK))
        .isInstanceOf(MarketReferenceBuildException.class)
        .hasMessageContaining("exactly one");
    assertThatThrownBy(() -> MarketReferenceBuilderMain.run(new String[] {
      "build", "--trading-day", "2026-08-11", "--partition-count", "5",
      "--source-dir", root.toString(),
      "--output-root", root.resolve("output").toString(),
      "--unsupported-option", root.resolve("unknown").toString()
    }, FIXTURE_CLOCK))
        .isInstanceOf(MarketReferenceBuildException.class)
        .hasMessageContaining("unknown option");
    assertThatThrownBy(() -> MarketReferenceBuilderMain.run(new String[] {
      "build", "--trading-day", "2026-08-11", "--partition-count", "10",
      "--source-dir", root.toString(), "--output-root", root.resolve("output").toString()
    }, FIXTURE_CLOCK))
        .isInstanceOf(MarketReferenceValidationException.class);
  }

  @Test
  void refusesUnfinishedStagingWithoutPublishingPartialFinal(@TempDir Path root)
      throws IOException {
    final Path sources = Files.createDirectory(root.resolve("sources"));
    copyOfficialSources(sources);
    final Path outputRoot = Files.createDirectory(root.resolve("approved"));
    final Path unfinished = Files.createDirectory(outputRoot.resolve(".2026-08-11.staging"));
    Files.writeString(unfinished.resolve("incomplete"), "an interrupted build");

    assertThatThrownBy(() -> MarketReferenceBuilderMain.run(new String[] {
      "build", "--trading-day", "2026-08-11", "--partition-count", "5",
      "--source-dir", sources.toString(),
      "--output-root", outputRoot.toString()
    }, FIXTURE_CLOCK))
        .isInstanceOf(MarketReferenceBuildException.class);
    assertThat(outputRoot.resolve("2026-08-11")).doesNotExist();
    assertThat(Files.readString(unfinished.resolve("incomplete")))
        .isEqualTo("an interrupted build");
  }

  private static void copyOfficialSources(Path sourceDirectory) throws IOException {
    for (SourceType type : SourceType.values()) {
      try (InputStream source =
          SingleDailyArtifactTest.class.getResourceAsStream(
              "/official-sources/" + type.fixtureFileName())) {
        if (source == null) {
          throw new IOException("missing source fixture for " + type);
        }
        Files.copy(source, sourceDirectory.resolve(type.fixtureFileName()));
      }
    }
  }
}
