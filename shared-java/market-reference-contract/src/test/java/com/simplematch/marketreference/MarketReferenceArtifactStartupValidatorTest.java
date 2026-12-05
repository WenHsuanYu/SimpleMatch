package com.simplematch.marketreference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class MarketReferenceArtifactStartupValidatorTest {
  private static final LocalDate TRADING_DAY = LocalDate.of(2026, 8, 11);
  private final MarketReferenceArtifactStartupValidator validator =
      new MarketReferenceArtifactStartupValidator(new ObjectMapper());

  @DisplayName("startup validates current Local routing and rejects archived Standard routing")
  @Test
  void validatesOnlyCurrentLocalTopology() throws IOException {
    final byte[] archived = resource("/market-reference-fixtures/market_reference.json");
    final String archivedChecksum =
        new String(
                resource("/market-reference-fixtures/market_reference.sha256"),
                StandardCharsets.US_ASCII)
            .trim();
    final var codec = new MarketReferenceArtifactCodec(new ObjectMapper());
    final var source = codec.read(archived);
    final var policy = new RoutingPolicy(source.routingPolicy().algorithmVersion(),
        5, 400, source.routingPolicy().assignments());
    final byte[] artifact = codec.write(new MarketReferenceArtifact(
        source.metadata(), source.marketRules(), source.marketSnapshot(), policy));
    final String checksum = ArtifactChecksum.sha256(artifact);

    final VerifiedMarketReferenceArtifact verified =
        validator.validate(artifact, checksum, TRADING_DAY);

    assertThat(verified.identity().value()).isEqualTo(TRADING_DAY + ":" + checksum);
    assertThat(verified.artifact().routingPolicy().assignments()).hasSize(1);
    assertThatThrownBy(
            () -> validator.validate(archived, archivedChecksum, TRADING_DAY))
        .isInstanceOf(MarketReferenceValidationException.class)
        .hasMessageContaining("incompatible topology");
  }

  @DisplayName("a startup checksum mismatch fails before parsing the fixture bytes")
  @Test
  void rejectsChecksumMismatchBeforeArtifactParsing() {
    assertThatThrownBy(
            () ->
                validator.validate(
                    "not json".getBytes(StandardCharsets.UTF_8), "a".repeat(64), TRADING_DAY))
        .isInstanceOf(MarketReferenceValidationException.class)
        .hasMessageContaining("checksum");
  }

  private byte[] resource(String path) throws IOException {
    return getClass().getResourceAsStream(path).readAllBytes();
  }
}
