package com.simplematch.marketreference.builder;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.simplematch.marketreference.ArtifactChecksum;
import com.simplematch.marketreference.ArtifactReleaseState;
import com.simplematch.marketreference.MarketReferenceArtifactCodec;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SingleDailyArtifactTest {
  private static final Clock FIXTURE_CLOCK =
      Clock.fixed(Instant.parse("2026-08-11T00:30:00Z"), ZoneOffset.UTC);

  @Test
  void createsOneDeployableLocalArtifactWithoutPredecessorOrHumanApproval(@TempDir Path root)
      throws IOException {
    final Path sources = Files.createDirectory(root.resolve("sources"));
    copyOfficialSources(sources);
    final Path outputRoot = root.resolve("approved/local");
    final String[] command = {
      "build", "--trading-day", "2026-08-11", "--source-dir", sources.toString(),
      "--output-root", outputRoot.toString()
    };

    MarketReferenceBuilderMain.run(command, FIXTURE_CLOCK);

    final Path day = outputRoot.resolve("2026-08-11");
    assertThat(outputRoot.resolve(".2026-08-11.staging")).doesNotExist();
    final byte[] bytes = Files.readAllBytes(day.resolve("market_reference.json"));
    final String calculated = ArtifactChecksum.sha256(bytes);
    assertThat(Files.readString(day.resolve("market_reference.sha256")).trim())
        .isEqualTo(calculated);
    assertThat(day.resolve("delivery/manifest.yaml")).exists();
    final var artifact =
        new MarketReferenceArtifactCodec(new ObjectMapper())
            .readVerified(bytes, calculated, java.time.LocalDate.of(2026, 8, 11));
    assertThat(artifact.metadata().releaseState()).isEqualTo(ArtifactReleaseState.FINAL);
    assertThat(artifact.routingPolicy().partitionCount()).isEqualTo(5);
    assertThat(artifact.routingPolicy().maximumInstrumentsPerPartition()).isEqualTo(400);
    assertThat(artifact.routingPolicy().assignments()).isNotEmpty();

    assertThatThrownBy(() -> MarketReferenceBuilderMain.run(command, FIXTURE_CLOCK))
        .isInstanceOf(MarketReferenceBuildException.class)
        .hasMessageContaining("already exists");
    assertThatThrownBy(() -> MarketReferenceBuilderMain.run(new String[] {
      "build", "--trading-day", "2026-08-11",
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
      "build", "--trading-day", "2026-08-11", "--fetch-live",
      "--source-dir", root.toString(), "--output-root", root.resolve("output").toString()
    }, FIXTURE_CLOCK))
        .isInstanceOf(MarketReferenceBuildException.class)
        .hasMessageContaining("exactly one");
    assertThatThrownBy(() -> MarketReferenceBuilderMain.run(new String[] {
      "build", "--trading-day", "2026-08-11", "--source-dir", root.toString(),
      "--output-root", root.resolve("output").toString(),
      "--unsupported-option", root.resolve("unknown").toString()
    }, FIXTURE_CLOCK))
        .isInstanceOf(MarketReferenceBuildException.class)
        .hasMessageContaining("unknown option");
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
      "build", "--trading-day", "2026-08-11", "--source-dir", sources.toString(),
      "--output-root", outputRoot.toString()
    }, FIXTURE_CLOCK))
        .isInstanceOf(MarketReferenceBuildException.class);
    assertThat(outputRoot.resolve("2026-08-11")).doesNotExist();
    assertThat(Files.readString(unfinished.resolve("incomplete")))
        .isEqualTo("an interrupted build");
  }

  private static void copyOfficialSources(Path sourceDirectory) throws IOException {
    for (OfficialSourceType type : OfficialSourceType.values()) {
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
