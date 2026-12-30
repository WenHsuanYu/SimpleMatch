package com.simplematch.marketreference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class MarketReferenceArtifactStartupValidatorTest {
  private static final LocalDate TRADING_DAY = LocalDate.of(2026, 8, 11);
  private final MarketReferenceArtifactValidator validator =
      new MarketReferenceArtifactValidator();

  @DisplayName("startup selects exact topology and preserves historical artifact identity")
  @Test
  void validatesSelectedTopologyAndExactBytes() throws IOException {
    final byte[] archived = resource("/market-reference-fixtures/market_reference.json");
    final var codec = new MarketReferenceArtifactCodec();
    final byte[] local = resource("/market-reference-fixtures/local_market_reference.json");
    assertThat(codec.read(codec.write(codec.read(local)))).isEqualTo(codec.read(local));
    final var source = codec.read(archived);
    final var policy = new RoutingPolicy(source.routingPolicy().algorithmVersion(),
        5, source.routingPolicy().assignments());
    final byte[] canonical = codec.write(new MarketReferenceArtifact(
        source.metadata(), source.marketRules(), source.marketSnapshot(), policy));
    final byte[] artifact = Arrays.copyOf(canonical, canonical.length + 1);
    artifact[canonical.length] = '\n';
    final String checksum = ArtifactChecksum.sha256(artifact);

    final VerifiedMarketReferenceArtifact verified =
        validator.verifyStartup(artifact, TRADING_DAY);

    assertThat(verified.identity().value()).isEqualTo(TRADING_DAY + ":" + checksum);
    assertThat(verified.artifact().routingPolicy().assignments()).hasSize(1);
    assertThat(validator.verifyStartup(local, TRADING_DAY).identity().contentSha256())
        .isEqualTo(ArtifactChecksum.sha256(local));
    assertThat(
        validator.verifyStartup(archived, TRADING_DAY, MatchingTopologyProfile.FIFTEEN_PARTITIONS)
        .identity().contentSha256()).isEqualTo(ArtifactChecksum.sha256(archived));
    assertThatThrownBy(
            () -> validator.verifyStartup(archived, TRADING_DAY))
        .isInstanceOf(MarketReferenceValidationException.class)
        .hasMessageContaining("incompatible topology");
    assertThatThrownBy(() -> validator.verifyStartup(local, TRADING_DAY,
        MatchingTopologyProfile.FIFTEEN_PARTITIONS))
        .isInstanceOf(MarketReferenceValidationException.class)
        .hasMessageContaining("incompatible topology");

    final byte[] fifteen = codec.write(new MarketReferenceArtifact(
        source.metadata(), source.marketRules(), source.marketSnapshot(),
        new RoutingPolicy(source.routingPolicy().algorithmVersion(), 15,
            List.of(new RoutingAssignment(source.routingPolicy().assignments().getFirst()
                .instrument(), 14)))));
    assertThat(
        validator.verifyStartup(fifteen, TRADING_DAY, MatchingTopologyProfile.FIFTEEN_PARTITIONS)
        .artifact().routingPolicy().assignments().getFirst().partitionId()).isEqualTo(14);
    final byte[] outOfRange = new String(fifteen, StandardCharsets.UTF_8)
        .replace("\"partitionId\":14", "\"partitionId\":15")
        .getBytes(StandardCharsets.UTF_8);
    assertThatThrownBy(() -> validator.verifyStartup(outOfRange, TRADING_DAY,
        MatchingTopologyProfile.FIFTEEN_PARTITIONS))
        .isInstanceOf(MarketReferenceValidationException.class)
        .hasMessageContaining("out-of-range partition");
  }

  private byte[] resource(String path) throws IOException {
    try (var stream = getClass().getResourceAsStream(path)) {
      return stream.readAllBytes();
    }
  }
}
