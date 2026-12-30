package com.simplematch.marketreference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class MarketReferenceArtifactCodecTest {
  private final MarketReferenceArtifactCodec codec =
      new MarketReferenceArtifactCodec();

  @DisplayName("canonical artifact bytes are deterministic and round-trip as FINAL")
  @Test
  void writesDeterministicBytesAndReadsFinalArtifact() {
    final MarketReferenceArtifact artifact = artifact();

    final byte[] first = codec.write(artifact);
    final byte[] second = codec.write(artifact);

    assertThat(first).isEqualTo(second);
    assertThat(codec.readFinal(first, LocalDate.of(2026, 8, 11))).isEqualTo(artifact);
    assertThat(new String(first, StandardCharsets.UTF_8)).contains("\"metadata\"");
    assertThat(new String(first, StandardCharsets.UTF_8))
        .doesNotContain("maximumInstrumentsPerPartition");
  }

  @Test
  void rejectsUnknownMissingAndTrailingArtifactData() {
    final String canonical = new String(codec.write(artifact()), StandardCharsets.UTF_8);
    for (String invalid : List.of(
        "{\"unknown\":1," + canonical.substring(1),
        canonical.replace("\"partitionCount\":5", "\"partitionCount\":5,\"unknown\":1"),
        canonical.replace("\"partitionCount\":5", "\"partitionCount\":5,\"maximumInstrumentsPerPartition\":1"),
        canonical.replace("\"partitionCount\":5,", ""),
        canonical.replace("\"partitionCount\":5", "\"partitionCount\":5.9"),
        canonical.replace("\"partitionCount\":5", "\"partitionCount\":\"5\""),
        canonical.replace("\"partitionId\":0", "\"partitionId\":0.9"),
        canonical.replace("\"partitionId\":0", "\"partitionId\":\"0\""),
        canonical.replace("\"partitionId\":0", "\"partitionId\":null"),
        canonical.replace("\"schemaVersion\":1,", ""),
        canonical + "{}")) {
      assertThatThrownBy(() -> codec.read(invalid.getBytes(StandardCharsets.UTF_8)))
          .isInstanceOf(MarketReferenceValidationException.class)
          .hasMessage("artifact must be valid canonical JSON");
    }
  }

  @DisplayName("one symbol cannot belong to two venues in the same trading-day artifact")
  @Test
  void rejectsTheSameSymbolAcrossVenuesIncludingUnsupportedInstruments() {
    final MarketReferenceArtifact original = artifact();
    final ArtifactInstrument duplicateSymbol =
        ArtifactInstrument.unsupported(new InstrumentRef("ROCO", "2330"), "NOT_LISTED_COMMON_STOCK");
    final List<ArtifactInstrument> instruments =
        new ArrayList<>(original.marketSnapshot().instruments());
    instruments.add(duplicateSymbol);
    final MarketReferenceArtifact invalid =
        new MarketReferenceArtifact(
            original.metadata(),
            original.marketRules(),
            new MarketSnapshot(instruments),
            original.routingPolicy());

    assertThatThrownBy(() -> codec.write(invalid))
        .isInstanceOf(MarketReferenceValidationException.class)
        .hasMessageContaining("duplicate instrument symbols");
  }

  private MarketReferenceArtifact artifact() {
    final InstrumentRef eligible = new InstrumentRef("XTAI", "2330");
    final InstrumentRef unsupported = new InstrumentRef("XTAI", "0050");
    return new MarketReferenceArtifact(
        new ArtifactMetadata(
            1,
            ArtifactReleaseState.FINAL,
            LocalDate.of(2026, 8, 11),
            "stable-least-loaded-v1",
            List.of(
                new SourceProvenance(
                    "twse-price-limits",
                    "https://openapi.twse.com.tw/v1/exchangeReport/TWT84U",
                    LocalDate.of(2026, 8, 11),
                    1_786_382_400_000L,
                    "a".repeat(64)))),
        new MarketRules(
            "phase1-tw-cash-v1",
            "TWD",
            List.of(
                new MarketRule(
                    "regular-board-common-stock",
                    1_000,
                    "twd-standard-v1")),
            List.of(
                new TickTableDefinition(
                    "twd-standard-v1",
                    List.of(
                        new TickBandDefinition(100_000L, 100L),
                        new TickBandDefinition(null, 5_000L))))),
        new MarketSnapshot(
            List.of(
                ArtifactInstrument.eligible(
                    eligible,
                    "regular-board-common-stock",
                    new ArtifactInstrument.PriceBand(10_000_000L, 9_000_000L, 11_000_000L)),
                ArtifactInstrument.unsupported(unsupported, "NOT_LISTED_COMMON_STOCK"))),
        new RoutingPolicy(
            "stable-least-loaded-v1",
            5,
            List.of(new RoutingAssignment(eligible, 0))));
  }
}
