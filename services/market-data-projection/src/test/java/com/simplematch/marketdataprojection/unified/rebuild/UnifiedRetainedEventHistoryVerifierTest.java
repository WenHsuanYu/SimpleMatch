package com.simplematch.marketdataprojection.unified.rebuild;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import com.google.protobuf.ByteString;
import com.simplematch.contracts.common.v2.Side;
import com.simplematch.contracts.common.v2.VenueInstrument;
import com.simplematch.contracts.matching.runtime.v1.ArtifactIdentity;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.MatchingEvent;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventIdentityV1;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventType;
import com.simplematch.contracts.matching.runtime.v1.OrderRested;
import com.simplematch.marketdataprojection.unified.source.UnifiedRetainedEventHistoryVerifier;
import com.simplematch.marketdataprojection.unified.source.UnifiedSourceHistoryFingerprint;
import com.simplematch.marketdataprojection.unified.source.VerifiedUnifiedSourceBoundary;
import com.simplematch.marketdataprojection.store.JdbcUnifiedMarketDataProjectionStore.SourceCheckpoint;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

class UnifiedRetainedEventHistoryVerifierTest {
  private static final String TOPIC = "matching.events";
  private final UnifiedRetainedEventHistoryVerifier verifier =
      new UnifiedRetainedEventHistoryVerifier();
  private final VerifiedUnifiedSourceBoundary pinned = mock(VerifiedUnifiedSourceBoundary.class);

  @Test
  void acceptsACompleteRetainedSourceRecordAndAllEmptyPartitions() throws Exception {
    final FinalMatchingEventEnvelope event = event();
    try (var consumer = source(Map.of(0, 1L), Map.of())) {
      consumer.schedulePollTask(() -> consumer.addRecord(new ConsumerRecord<>(
          TOPIC, 0, 0L, event.eventIdBytes(), event.event().toByteArray())));

      assertThatCode(() -> verifier.verify(consumer, pinned)).doesNotThrowAnyException();
      verify(pinned).requireEvent(any(FinalMatchingEventEnvelope.class));
    }
  }

  @Test
  void refusesTruncationEvenIfInitialBrokerMetadataHadPassed() {
    try (var consumer = source(Map.of(), Map.of(2, 1L))) {
      assertThatThrownBy(() -> verifier.verify(consumer, pinned))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("partition 2")
          .hasMessageContaining("offset 0");
    }
  }

  @Test
  void refusesPhysicalOffsetGapInsideClaimedRetainedHistory() {
    try (var consumer = source(Map.of(0, 2L), Map.of())) {
      consumer.schedulePollTask(() -> consumer.addRecord(
          new ConsumerRecord<>(TOPIC, 0, 1L, new byte[32], new byte[] {1})));

      assertThatThrownBy(() -> verifier.verify(consumer, pinned))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("offset gap")
          .hasMessageContaining("partition 0");
    }
  }

  @Test
  void refusesMalformedEventBeforeItCanBeReplayedIntoClearedState() {
    try (var consumer = source(Map.of(0, 1L), Map.of())) {
      consumer.schedulePollTask(() -> consumer.addRecord(
          new ConsumerRecord<>(TOPIC, 0, 0L, new byte[32], new byte[] {1, 2, 3})));

      assertThatThrownBy(() -> verifier.verify(consumer, pinned))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("invalid transport or identity");
    }
  }

  @Test
  void rejectsSameEndOffsetButDifferentCommittedSourcePrefix() throws Exception {
    final FinalMatchingEventEnvelope event = event();
    try (var consumer = source(Map.of(0, 1L), Map.of())) {
      consumer.schedulePollTask(() -> consumer.addRecord(new ConsumerRecord<>(
          TOPIC, 0, 0L, event.eventIdBytes(), event.event().toByteArray())));
      assertThatThrownBy(() -> verifier.verify(consumer, pinned,
          partition -> partition == 0
              ? new SourceCheckpoint(1L, ByteString.copyFrom(new byte[32]))
              : new SourceCheckpoint(0L, ByteString.copyFrom(new byte[32]))))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("differs from committed PostgreSQL prefix");
    }
  }

  @Test
  void acceptsExactCommittedPrefixIncludingAllVisibleAndInvisibleRecords() throws Exception {
    final FinalMatchingEventEnvelope event = event();
    final byte[] digest = UnifiedSourceHistoryFingerprint.advance(
        UnifiedSourceHistoryFingerprint.empty(), event.eventIdBytes(), event.payloadSha256());
    try (var consumer = source(Map.of(0, 1L), Map.of())) {
      consumer.schedulePollTask(() -> consumer.addRecord(new ConsumerRecord<>(
          TOPIC, 0, 0L, event.eventIdBytes(), event.event().toByteArray())));
      assertThatCode(() -> verifier.verify(consumer, pinned,
          partition -> partition == 0
              ? new SourceCheckpoint(1L, ByteString.copyFrom(digest))
              : new SourceCheckpoint(0L, ByteString.copyFrom(new byte[32]))))
          .doesNotThrowAnyException();
    }
  }

  private static MockConsumer<Object, Object> source(
      Map<Integer, Long> endings, Map<Integer, Long> beginnings) {
    final var consumer = new MockConsumer<Object, Object>(OffsetResetStrategy.EARLIEST);
    final Map<TopicPartition, Long> starts = new HashMap<>();
    final Map<TopicPartition, Long> ends = new HashMap<>();
    for (int id = 0; id < 5; id++) {
      final TopicPartition partition = new TopicPartition(TOPIC, id);
      starts.put(partition, beginnings.getOrDefault(id, 0L));
      ends.put(partition, endings.getOrDefault(id, 0L));
    }
    consumer.updateBeginningOffsets(starts);
    consumer.updateEndOffsets(ends);
    return consumer;
  }

  private static FinalMatchingEventEnvelope event() throws Exception {
    final String session = "2026-08-17-regular";
    final UUID commandId = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");
    final MatchingEvent matching = MatchingEvent.newBuilder()
        .setSchemaVersion(1)
        .setIdentityVersion(1)
        .setEventId(ByteString.copyFrom(
            MatchingEventIdentityV1.eventId(session, 0, commandId, 0)))
        .setTradingSessionId(session)
        .setPartitionId(0)
        .setSourceCommandId(commandId.toString())
        .setSourceInputOffset(1)
        .setOutputIndex(0)
        .setArtifactIdentity(ArtifactIdentity.newBuilder()
            .setTradingDay("2026-08-17")
            .setContentSha256("a".repeat(64)))
        .setRoutingAlgorithmVersion("routing-v1")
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
