package com.simplematch.marketdataprojection.unified.source;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import com.simplematch.contracts.common.v2.Side;
import com.simplematch.contracts.common.v2.VenueInstrument;
import com.simplematch.contracts.matching.runtime.v1.ArtifactIdentity;
import com.simplematch.contracts.matching.runtime.v1.CommandHeader;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.MatchingCommand;
import com.simplematch.contracts.matching.runtime.v1.MatchingEvent;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventIdentityV1;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventType;
import com.simplematch.contracts.matching.runtime.v1.OpenBarrier;
import com.simplematch.contracts.matching.runtime.v1.OrderRested;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

class UnifiedSourceBoundaryVerifierTest {
  private static final String COMMANDS = "matching.commands";
  private static final String EVENTS = "matching.events";
  private static final String DAY = "2026-08-17";
  private static final String SESSION = DAY + "-regular";
  private static final String ARTIFACT = "a".repeat(64);
  private static final String ROUTING = "routing-v1";
  private static final String IMAGE = "sha256:" + "b".repeat(64);

  @Test
  void provesEveryLocalInitialBarrierAndPinsLaterMatchingEvents() throws Exception {
    try (var commands = consumer(COMMANDS, Map.of());
        var events = consumer(EVENTS, Map.of())) {
      enqueueBarriers(commands, Map.of());
      final VerifiedUnifiedSourceBoundary verified =
          new UnifiedSourceBoundaryVerifier(Duration.ofSeconds(1)).verify(commands, events);

      assertThat(verified.tradingSessionId()).isEqualTo(SESSION);
      assertThat(verified.artifactIdentity().getContentSha256()).isEqualTo(ARTIFACT);
      assertThatCode(() -> verified.requireEvent(event(SESSION, ARTIFACT, ROUTING)))
          .doesNotThrowAnyException();
      assertThatThrownBy(() -> verified.requireEvent(event(SESSION, "c".repeat(64), ROUTING)))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("artifact");
      assertThatThrownBy(() -> verified.requireEvent(event(SESSION, ARTIFACT, "other-routing")))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("routing");
    }
  }

  @Test
  void refusesAnyTruncatedMatchingEventPartitionEvenWhenNoEventWasPublished() {
    try (var commands = consumer(COMMANDS, Map.of());
        var events = consumer(EVENTS, Map.of(3, 1L))) {
      enqueueBarriers(commands, Map.of());
      assertThatThrownBy(() -> new UnifiedSourceBoundaryVerifier(Duration.ofMillis(100))
          .verify(commands, events))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("matching.events")
          .hasMessageContaining("3");
    }
  }

  @Test
  void refusesTruncatedCommandHistoryOrMissingFirstBarrier() {
    try (var commands = consumer(COMMANDS, Map.of(2, 1L));
        var events = consumer(EVENTS, Map.of())) {
      enqueueBarriers(commands, Map.of());
      assertThatThrownBy(() -> new UnifiedSourceBoundaryVerifier(Duration.ofMillis(100))
          .verify(commands, events))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("matching.commands")
          .hasMessageContaining("2");
    }
    try (var commands = consumer(COMMANDS, Map.of());
        var events = consumer(EVENTS, Map.of())) {
      enqueueBarriers(commands, Map.of(4, false));
      assertThatThrownBy(() -> new UnifiedSourceBoundaryVerifier(Duration.ofMillis(100))
          .verify(commands, events))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("Open Barrier")
          .hasMessageContaining("4");
    }
  }

  @Test
  void refusesInconsistentBarrierRoutingEvenWithFiveValidFirstOffsets() {
    try (var commands = consumer(COMMANDS, Map.of());
        var events = consumer(EVENTS, Map.of())) {
      enqueueBarriers(commands, Map.of(4, "other-routing"));
      assertThatThrownBy(() -> new UnifiedSourceBoundaryVerifier(Duration.ofSeconds(1))
          .verify(commands, events))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("routing");
    }
  }

  @Test
  void refusesTextOrMismatchingRawKafkaBarrierKeys() {
    for (String wrongKey : List.of("wrong-key", "text-key")) {
      try (var commands = consumer(COMMANDS, Map.of());
          var events = consumer(EVENTS, Map.of())) {
        enqueueBarriers(commands, Map.of(3, wrongKey));
        assertThatThrownBy(() -> new UnifiedSourceBoundaryVerifier(Duration.ofSeconds(1))
            .verify(commands, events))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("Open Barrier")
            .hasMessageContaining("3");
      }
    }
  }

  @Test
  void refusesDuplicateCanonicalCommandIdsAcrossInitialPartitions() {
    try (var commands = consumer(COMMANDS, Map.of());
        var events = consumer(EVENTS, Map.of())) {
      final String firstId = open(0, ROUTING).getHeader().getCommandId();
      enqueueBarriers(commands, Map.of(), Map.of(1, firstId));
      assertThatThrownBy(() -> new UnifiedSourceBoundaryVerifier(Duration.ofSeconds(1))
          .verify(commands, events))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("duplicate");
    }
  }

  @Test
  void refusesNoncanonicalUuidEvenWhenRawKeyMatchesHeader() {
    try (var commands = consumer(COMMANDS, Map.of());
        var events = consumer(EVENTS, Map.of())) {
      final String upper = open(2, ROUTING).getHeader().getCommandId()
          .toUpperCase(java.util.Locale.ROOT);
      enqueueBarriers(commands, Map.of(), Map.of(2, upper));
      assertThatThrownBy(() -> new UnifiedSourceBoundaryVerifier(Duration.ofSeconds(1))
          .verify(commands, events))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("canonical");
    }
  }

  private static MockConsumer<Object, Object> consumer(
      String topic, Map<Integer, Long> beginnings) {
    final var consumer = new MockConsumer<Object, Object>(OffsetResetStrategy.EARLIEST);
    final List<PartitionInfo> partitions = new ArrayList<>();
    final Map<TopicPartition, Long> earliest = new HashMap<>();
    final Map<TopicPartition, Long> latest = new HashMap<>();
    for (int partition = 0; partition < 5; partition++) {
      partitions.add(new PartitionInfo(topic, partition, null, null, null));
      final var position = new TopicPartition(topic, partition);
      earliest.put(position, beginnings.getOrDefault(partition, 0L));
      latest.put(position, COMMANDS.equals(topic) ? 1L : 0L);
    }
    consumer.updatePartitions(topic, partitions);
    consumer.updateBeginningOffsets(earliest);
    consumer.updateEndOffsets(latest);
    return consumer;
  }

  private static void enqueueBarriers(
      MockConsumer<Object, Object> commands, Map<Integer, ?> differences) {
    enqueueBarriers(commands, differences, Map.of());
  }

  private static void enqueueBarriers(
      MockConsumer<Object, Object> commands, Map<Integer, ?> differences,
      Map<Integer, String> commandIds) {
    commands.schedulePollTask(() -> {
      for (int partition = 0; partition < 5; partition++) {
        if (Boolean.FALSE.equals(differences.get(partition))) {
          continue;
        }
        final String routing = differences.get(partition) instanceof String value ? value : ROUTING;
        final MatchingCommand original = open(partition, routing);
        final String override = commandIds.get(partition);
        final MatchingCommand command = override == null ? original : original.toBuilder()
            .setHeader(original.getHeader().toBuilder().setCommandId(override)).build();
        final Object key;
        if ("wrong-key".equals(differences.get(partition))) {
          key = "bad-key".getBytes(StandardCharsets.UTF_8);
        } else if ("text-key".equals(differences.get(partition))) {
          key = command.getHeader().getCommandId();
        } else {
          key = command.getHeader().getCommandId().getBytes(StandardCharsets.UTF_8);
        }
        commands.addRecord(new ConsumerRecord<>(
            COMMANDS, partition, 0L, key, command.toByteArray()));
      }
    });
  }

  private static MatchingCommand open(int partition, String routing) {
    return MatchingCommand.newBuilder()
        .setHeader(CommandHeader.newBuilder()
            .setSchemaVersion(1)
            .setCommandId(UUID.nameUUIDFromBytes(
                ("barrier-" + partition).getBytes(StandardCharsets.UTF_8)).toString())
            .setTradingSessionId(SESSION)
            .setPartitionId(partition)
            .setArtifactIdentity(ArtifactIdentity.newBuilder()
                .setTradingDay(DAY).setContentSha256(ARTIFACT))
            .setRoutingAlgorithmVersion(routing))
        .setOpenBarrier(OpenBarrier.newBuilder()
            .setExpectedPartitionCount(5)
            .setEventSchemaVersion(1)
            .setEventIdentityVersion(1)
            .setMatchingImageDigest(IMAGE))
        .build();
  }

  private static FinalMatchingEventEnvelope event(
      String session, String artifact, String routing) throws Exception {
    final UUID commandId = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");
    final MatchingEvent matching = MatchingEvent.newBuilder()
        .setSchemaVersion(1)
        .setIdentityVersion(1)
        .setEventId(ByteString.copyFrom(MatchingEventIdentityV1.eventId(
            session, 0, commandId, 0)))
        .setTradingSessionId(session)
        .setPartitionId(0)
        .setSourceCommandId(commandId.toString())
        .setSourceInputOffset(1)
        .setOutputIndex(0)
        .setArtifactIdentity(ArtifactIdentity.newBuilder()
            .setTradingDay(DAY).setContentSha256(artifact))
        .setRoutingAlgorithmVersion(routing)
        .setEventType(MatchingEventType.MATCHING_EVENT_TYPE_ORDER_RESTED)
        .setOrderRested(OrderRested.newBuilder()
            .setOrderId("123e4567-e89b-12d3-a456-426614174001")
            .setAccountId("123e4567-e89b-12d3-a456-426614174002")
            .setInstrument(VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2330"))
            .setSide(Side.SIDE_BUY)
            .setLeavesQuantityShares(10).setRestingPriceUnits(100))
        .build();
    return FinalMatchingEventEnvelope.parse(matching.toByteArray());
  }
}
