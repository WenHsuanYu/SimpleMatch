package com.simplematch.riskservice.admission;

import static org.assertj.core.api.Assertions.assertThat;

import com.simplematch.marketreference.MarketReferenceArtifactValidator;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.marketreference.VerifiedMarketReferenceArtifact;
import com.simplematch.proto.v1.matching.MatchingCommand;
import com.simplematch.riskservice.outbox.OutboxRecord;
import java.io.IOException;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** Verifies that Risk creates deterministic barriers for each selected Matching owner. */
class MatchingBarrierOutboxFactoryTest {
  @DisplayName("Open and Close Barriers cover the selected topology with stable identities")
  @ParameterizedTest
  @EnumSource(MatchingTopologyProfile.class)
  void createsStableOpenAndCloseBarriers(MatchingTopologyProfile profile) throws Exception {
    final String resourceName = profile == MatchingTopologyProfile.FIVE_PARTITIONS
        ? "/market-reference/market_reference_local.json"
        : "/market-reference/market_reference.json";
    final VerifiedMarketReferenceArtifact artifact = new MarketReferenceArtifactValidator()
        .verifyStartup(resource(resourceName), LocalDate.of(2026, 8, 11), profile);
    final String tradingSessionId = "2026-08-11-regular";
    final MatchingBarrierOutboxFactory factory =
        new MatchingBarrierOutboxFactory(
            "matching.commands",
            artifact,
            "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            Clock.fixed(Instant.ofEpochMilli(100L), ZoneOffset.UTC));

    final List<OutboxRecord> open = factory.createOpenBarriers(tradingSessionId);
    final List<OutboxRecord> close = factory.createCloseBarriers(tradingSessionId);

    assertThat(open).hasSize(profile.partitionCount());
    assertThat(close).hasSize(profile.partitionCount());
    for (int partition = 0; partition < profile.partitionCount(); partition++) {
      final OutboxRecord record = open.get(partition);
      final MatchingCommand command = MatchingCommand.parseFrom(record.payloadEnvelope().payload());
      assertThat(record.routing().topic()).isEqualTo("matching.commands");
      assertThat(record.routing().messageKey()).isEqualTo(command.getHeader().getCommandId());
      assertThat(command.getOpenBarrier().getExpectedPartitionCount())
          .isEqualTo(profile.partitionCount());
      assertThat(command.getOpenBarrier().getEventSchemaVersion()).isEqualTo(1);
      assertThat(command.getOpenBarrier().getMatchingImageDigest())
          .isEqualTo("sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
      assertThat(command.getHeader().getPartitionId()).isEqualTo(partition);
      assertThat(command.getHeader().getArtifactIdentity().getContentSha256())
          .isEqualTo(artifact.identity().contentSha256());
      assertThat(command.getHeader().getRoutingAlgorithmVersion())
          .isEqualTo(artifact.artifact().routingPolicy().algorithmVersion());
      assertThat(record.routing().kafkaPartitionId()).isEqualTo(partition);
      assertThat(close.get(partition).routing().kafkaPartitionId()).isEqualTo(partition);
      assertThat(MatchingCommand.parseFrom(close.get(partition).payloadEnvelope().payload())
              .hasCloseBarrier())
          .isTrue();
    }
    assertThat(factory.createOpenBarriers(tradingSessionId)).isEqualTo(open);
    assertThat(factory.createCloseBarriers(tradingSessionId)).isEqualTo(close);
  }

  private static byte[] resource(String path) throws IOException {
    return MatchingBarrierOutboxFactoryTest.class.getResourceAsStream(path).readAllBytes();
  }
}
