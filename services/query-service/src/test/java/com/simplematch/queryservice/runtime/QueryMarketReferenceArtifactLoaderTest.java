package com.simplematch.queryservice.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.simplematch.marketreference.ArtifactChecksum;
import com.simplematch.marketreference.MarketReferenceValidationException;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.queryservice.config.QueryServiceProperties;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.Objects;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.core.io.DefaultResourceLoader;

/** Query verifies a mounted FINAL artifact against its selected Matching topology. */
class QueryMarketReferenceArtifactLoaderTest {
  private static final LocalDate DAY = LocalDate.of(2026, 8, 11);
  private final ObjectMapper mapper = new ObjectMapper();
  @TempDir Path workspace;

  @Test
  void acceptsExplicitLocalProfileAndPreservesOriginalStandardDefault() throws Exception {
    final byte[] standard = standardFixture();
    final byte[] local = localFixture(standard);
    final var localProperties = mounted(local, ArtifactChecksum.sha256(local));
    final var accepted = loader(localProperties, MatchingTopologyProfile.LOCAL_5_400).load(DAY);
    assertThat(accepted.artifact().routingPolicy().partitionCount()).isEqualTo(5);
    assertThat(accepted.artifact().routingPolicy().maximumInstrumentsPerPartition())
        .isEqualTo(400);
    assertThatThrownBy(() -> loader(localProperties, MatchingTopologyProfile.STANDARD_15_150)
        .load(DAY)).isInstanceOf(MarketReferenceValidationException.class);
    assertThatThrownBy(() -> originalLoader(localProperties).load(DAY))
        .isInstanceOf(MarketReferenceValidationException.class);

    final var standardProperties = mounted(standard, ArtifactChecksum.sha256(standard));
    assertThat(originalLoader(standardProperties).load(DAY).artifact().routingPolicy()
        .partitionCount()).isEqualTo(15);
    assertThatThrownBy(() -> loader(standardProperties, MatchingTopologyProfile.LOCAL_5_400)
        .load(DAY)).isInstanceOf(MarketReferenceValidationException.class);
  }

  @Test
  void rejectsInvalidChecksumTradingDayAndMissingSelectedProfile() throws Exception {
    final byte[] local = localFixture(standardFixture());
    final var valid = mounted(local, ArtifactChecksum.sha256(local));
    assertThatThrownBy(() -> loader(valid, MatchingTopologyProfile.LOCAL_5_400)
        .load(DAY.plusDays(1))).isInstanceOf(MarketReferenceValidationException.class);
    final var wrongChecksum = mounted(local, "0".repeat(64));
    assertThatThrownBy(() -> loader(wrongChecksum, MatchingTopologyProfile.LOCAL_5_400)
        .load(DAY)).isInstanceOf(MarketReferenceValidationException.class);
    assertThatThrownBy(() -> loader(valid, null))
        .isInstanceOf(NullPointerException.class);
  }

  private QueryMarketReferenceArtifactLoader loader(
      QueryServiceProperties properties, MatchingTopologyProfile profile) {
    return new QueryMarketReferenceArtifactLoader(
        new DefaultResourceLoader(), mapper, properties, profile);
  }

  private QueryMarketReferenceArtifactLoader originalLoader(QueryServiceProperties properties) {
    return new QueryMarketReferenceArtifactLoader(new DefaultResourceLoader(), mapper, properties);
  }

  private QueryServiceProperties mounted(byte[] bytes, String checksum) throws IOException {
    final Path artifact = workspace.resolve("market_reference.json");
    final Path digest = workspace.resolve("market_reference.sha256");
    Files.write(artifact, bytes);
    Files.writeString(digest, checksum);
    return new QueryServiceProperties(null, null, null,
        new QueryServiceProperties.MarketReference(
            artifact.toUri().toString(), digest.toUri().toString(), DAY.toString(), true), null);
  }

  private static byte[] standardFixture() throws IOException {
    try (var input = Objects.requireNonNull(QueryMarketReferenceArtifactLoaderTest.class
        .getResourceAsStream("/market-reference-fixtures/market_reference.json"))) {
      return input.readAllBytes();
    }
  }

  private byte[] localFixture(byte[] standard) throws IOException {
    final ObjectNode root = (ObjectNode) mapper.readTree(standard);
    final ObjectNode routing = (ObjectNode) root.path("routingPolicy");
    routing.put("partitionCount", 5);
    routing.put("maximumInstrumentsPerPartition", 400);
    return mapper.writeValueAsBytes(root);
  }
}
