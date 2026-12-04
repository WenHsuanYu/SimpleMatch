package com.simplematch.riskservice.admission;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.simplematch.contracts.matching.runtime.v1.MatchingCommand;
import com.simplematch.marketreference.ArtifactChecksum;
import com.simplematch.marketreference.MarketReferenceArtifact;
import com.simplematch.marketreference.MarketReferenceArtifactCodec;
import com.simplematch.marketreference.MarketReferenceArtifactStartupValidator;
import com.simplematch.marketreference.MarketReferenceValidationException;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.marketreference.RoutingPolicy;
import com.simplematch.marketreference.VerifiedMarketReferenceArtifact;
import com.simplematch.riskservice.outbox.OutboxRecord;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** Verifies that Risk creates deterministic barriers for each selected Matching owner. */
class MatchingBarrierOutboxFactoryTest {
  private final MatchingBarrierOutboxFactory factory =
      new MatchingBarrierOutboxFactory(
          "matching.commands",
          artifact(),
          "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
          Clock.fixed(Instant.ofEpochMilli(100L), ZoneOffset.UTC));

  @DisplayName("open creates fifteen explicit-partition commands with one shared daily identity")
  @Test
  void createsOpenBarriersForEveryPartition() throws Exception {
    final List<OutboxRecord> records = factory.open("2026-08-11-regular");

    assertThat(records).hasSize(15);
    for (int partition = 0; partition < 15; partition++) {
      final OutboxRecord record = records.get(partition);
      final MatchingCommand command = MatchingCommand.parseFrom(record.payloadEnvelope().payload());

      assertThat(record.routing().topic()).isEqualTo("matching.commands");
      assertThat(record.routing().kafkaPartitionId()).isEqualTo(partition);
      assertThat(record.routing().messageKey()).isEqualTo(command.getHeader().getCommandId());
      assertThat(command.getHeader().getPartitionId()).isEqualTo(partition);
      assertThat(command.getOpenBarrier().getExpectedPartitionCount()).isEqualTo(15);
      assertThat(command.getOpenBarrier().getEventSchemaVersion()).isEqualTo(1);
      assertThat(command.getOpenBarrier().getEventIdentityVersion()).isEqualTo(1);
      assertThat(command.getOpenBarrier().getMatchingImageDigest())
          .isEqualTo("sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
      assertThat(command.getHeader().getArtifactIdentity().getContentSha256())
          .isEqualTo(artifact().identity().contentSha256());
    }
  }

  @DisplayName(
      "repeated barrier construction is byte-identical and close uses the same partition map")
  @Test
  void createsStableOpenAndCloseBarriers() throws Exception {
    final List<OutboxRecord> firstOpen = factory.open("2026-08-11-regular");
    final List<OutboxRecord> replayOpen = factory.open("2026-08-11-regular");
    final List<OutboxRecord> close = factory.close("2026-08-11-regular");

    assertThat(replayOpen).isEqualTo(firstOpen);
    assertThat(close).hasSize(15);
    assertThat(
            MatchingCommand.parseFrom(close.get(0).payloadEnvelope().payload()).hasCloseBarrier())
        .isTrue();
    assertThat(close)
        .extracting(record -> record.routing().kafkaPartitionId())
        .containsExactlyElementsOf(
            firstOpen.stream().map(record -> record.routing().kafkaPartitionId()).toList());
  }

  @DisplayName("approved Local artifact creates exactly five pinned Open and Close Barriers")
  @Test
  void createsBarriersForApprovedLocalFleet() throws Exception {
    assertLocalBarriers(approvedLocalArtifact(), "2026-08-17-regular");
  }

  @DisplayName("tracked synthetic Local fixture preserves five-owner barrier contract")
  @Test
  void createsLocalBarriersWithoutDependingOnUntrackedApprovalFiles() throws Exception {
    final VerifiedMarketReferenceArtifact local = syntheticLocalArtifact();
    assertLocalBarriers(local, "2026-08-11-regular");
    assertThatThrownBy(
            () ->
                new MatchingBarrierOutboxFactory(
                    "matching.commands",
                    local,
                    MatchingTopologyProfile.STANDARD_15_150,
                    "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    Clock.fixed(Instant.ofEpochMilli(100L), ZoneOffset.UTC)))
        .isInstanceOf(MarketReferenceValidationException.class)
        .hasMessageContaining("incompatible topology");
  }

  private static void assertLocalBarriers(
      VerifiedMarketReferenceArtifact local, String tradingSessionId) throws Exception {
    final MatchingBarrierOutboxFactory localFactory =
        new MatchingBarrierOutboxFactory(
            "matching.commands",
            local,
            MatchingTopologyProfile.LOCAL_5_400,
            "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            Clock.fixed(Instant.ofEpochMilli(100L), ZoneOffset.UTC));

    final List<OutboxRecord> open = localFactory.open(tradingSessionId);
    final List<OutboxRecord> close = localFactory.close(tradingSessionId);

    assertThat(open).hasSize(5);
    assertThat(close).hasSize(5);
    for (int partition = 0; partition < 5; partition++) {
      final OutboxRecord record = open.get(partition);
      final MatchingCommand command = MatchingCommand.parseFrom(record.payloadEnvelope().payload());
      assertThat(record.routing().messageKey()).isEqualTo(command.getHeader().getCommandId());
      assertThat(command.getOpenBarrier().getExpectedPartitionCount()).isEqualTo(5);
      assertThat(command.getHeader().getPartitionId()).isEqualTo(partition);
      assertThat(command.getHeader().getArtifactIdentity().getContentSha256())
          .isEqualTo(local.identity().contentSha256());
      assertThat(command.getHeader().getRoutingAlgorithmVersion())
          .isEqualTo(local.artifact().routingPolicy().algorithmVersion());
      assertThat(record.routing().kafkaPartitionId()).isEqualTo(partition);
      assertThat(close.get(partition).routing().kafkaPartitionId()).isEqualTo(partition);
      assertThat(MatchingCommand.parseFrom(close.get(partition).payloadEnvelope().payload())
              .hasCloseBarrier())
          .isTrue();
    }
    assertThat(localFactory.open(tradingSessionId)).isEqualTo(open);
  }

  private static VerifiedMarketReferenceArtifact syntheticLocalArtifact() throws IOException {
    final MarketReferenceArtifactCodec codec = new MarketReferenceArtifactCodec(new ObjectMapper());
    final MarketReferenceArtifact standard =
        codec.read(resource("/market-reference/market_reference.json"));
    final MarketReferenceArtifact synthetic =
        new MarketReferenceArtifact(
            standard.metadata(),
            standard.marketRules(),
            standard.marketSnapshot(),
            new RoutingPolicy(
                standard.routingPolicy().algorithmVersion(),
                5,
                400,
                standard.routingPolicy().assignments()));
    final byte[] bytes = codec.write(synthetic);
    return new MarketReferenceArtifactStartupValidator(new ObjectMapper())
        .validate(
            bytes,
            ArtifactChecksum.sha256(bytes),
            LocalDate.of(2026, 8, 11),
            MatchingTopologyProfile.LOCAL_5_400);
  }

  private static VerifiedMarketReferenceArtifact approvedLocalArtifact() throws IOException {
    final Path approved =
        Path.of("..", "..", "config", "market-reference", "approved", "local", "2026-08-17");
    Assumptions.assumeTrue(
        Files.isRegularFile(approved.resolve("market_reference.json"))
            && Files.isRegularFile(approved.resolve("market_reference.sha256"))
            && Files.isRegularFile(approved.resolve("approval-report.json"))
            && Files.isRegularFile(approved.resolve("derivation-review.json")),
        "approved Local artifact is a separate untracked delivery input");
    final byte[] bytes = Files.readAllBytes(approved.resolve("market_reference.json"));
    final String checksum = Files.readString(approved.resolve("market_reference.sha256")).trim();
    final JsonNode approval =
        new ObjectMapper().readTree(Files.readAllBytes(approved.resolve("approval-report.json")));
    final JsonNode derivation =
        new ObjectMapper().readTree(Files.readAllBytes(approved.resolve("derivation-review.json")));
    assertThat(checksum)
        .isEqualTo("3107a01e84724fc0742b6648ceeb158409d7bea69f2179a5a35769613ee0295c");
    assertThat(ArtifactChecksum.sha256(bytes)).isEqualTo(checksum);
    assertThat(approval.path("contentSha256").asText()).isEqualTo(checksum);
    assertThat(approval.path("artifactIdentity").asText()).isEqualTo("2026-08-17:" + checksum);
    assertThat(derivation.path("approvalStatus").asText()).isEqualTo("APPROVED");
    assertThat(derivation.path("localArtifactIdentity").asText())
        .isEqualTo("2026-08-17:" + checksum);
    return new MarketReferenceArtifactStartupValidator(new ObjectMapper())
        .validate(
            bytes,
            checksum,
            LocalDate.of(2026, 8, 17),
            MatchingTopologyProfile.LOCAL_5_400);
  }

  private static VerifiedMarketReferenceArtifact artifact() {
    try {
      return new MarketReferenceArtifactStartupValidator(new ObjectMapper())
          .validate(
              resource("/market-reference/market_reference.json"),
              new String(
                      resource("/market-reference/market_reference.sha256"),
                      StandardCharsets.US_ASCII)
                  .trim(),
              LocalDate.of(2026, 8, 11));
    } catch (IOException failure) {
      throw new IllegalStateException(failure);
    }
  }

  private static byte[] resource(String path) throws IOException {
    return MatchingBarrierOutboxFactoryTest.class.getResourceAsStream(path).readAllBytes();
  }
}
