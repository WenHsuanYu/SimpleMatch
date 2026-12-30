package com.simplematch.marketdata.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.marketdata.store.JdbcSourceLedger.Generation;
import com.simplematch.proto.v1.ArtifactIdentity;
import com.simplematch.proto.v1.matching.CommandHeader;
import com.simplematch.proto.v1.matching.MatchingCommand;
import com.simplematch.proto.v1.matching.OpenBarrier;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.util.UUID;
import java.util.stream.IntStream;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

class RetainedOpenBarrierValidatorTest {
  private static final String IMAGE = "sha256:" + "b".repeat(64);
  private final Generation generation = new Generation(
      UUID.randomUUID(), "2026-12-01-regular", LocalDate.of(2026, 12, 1),
      "a".repeat(64), "stable-least-loaded-v1", 15);

  @Test
  void allFifteenInitialBarriersAreRequiredAndBoundToSelectedTopology() {
    final var barriers = IntStream.range(0, 15)
        .mapToObj(partition -> barrier(partition, 15)).toList();
    for (var record : barriers) {
      assertThat(RetainedOpenBarrierValidator.verify(record, generation, IMAGE))
          .isEqualTo(new String(record.key(), StandardCharsets.UTF_8));
    }
    assertThat(RetainedOpenBarrierValidator.fingerprint(barriers, 15)).hasSize(32);
    assertThatThrownBy(() -> RetainedOpenBarrierValidator.fingerprint(
        barriers.subList(0, 14), 15)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> RetainedOpenBarrierValidator.verify(
        barrier(14, 5), generation, IMAGE)).isInstanceOf(IllegalStateException.class);
    assertThatThrownBy(() -> RetainedOpenBarrierValidator.verify(
        barrier(15, 15), generation, IMAGE)).isInstanceOf(IllegalStateException.class);
  }

  private ConsumerRecord<byte[], byte[]> barrier(int partition, int expectedCount) {
    final String id = UUID.randomUUID().toString();
    final var command = MatchingCommand.newBuilder()
        .setHeader(CommandHeader.newBuilder()
            .setCommandId(id).setPartitionId(partition)
            .setTradingSessionId(generation.tradingSessionId())
            .setArtifactIdentity(ArtifactIdentity.newBuilder()
                .setTradingDay(generation.artifactDay().toString())
                .setContentSha256(generation.artifactSha256()))
            .setRoutingAlgorithmVersion(generation.routingAlgorithmVersion()))
        .setOpenBarrier(OpenBarrier.newBuilder()
            .setExpectedPartitionCount(expectedCount).setEventSchemaVersion(1)
            .setMatchingImageDigest(IMAGE))
        .build();
    return new ConsumerRecord<>("matching.commands", partition, 0,
        id.getBytes(StandardCharsets.UTF_8), command.toByteArray());
  }
}
