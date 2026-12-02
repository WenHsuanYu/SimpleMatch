package com.simplematch.marketdataprojection.unified.kafka;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.protobuf.ByteString;
import com.simplematch.contracts.common.v2.Side;
import com.simplematch.contracts.common.v2.VenueInstrument;
import com.simplematch.contracts.matching.runtime.v1.ArtifactIdentity;
import com.simplematch.contracts.matching.runtime.v1.MatchingEvent;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventIdentityV1;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventType;
import com.simplematch.contracts.matching.runtime.v1.OrderRested;
import com.simplematch.marketdataprojection.runtime.MarketDataProjectionHandler;
import com.simplematch.marketdataprojection.runtime.MarketDataProjectionResult;
import com.simplematch.marketdataprojection.runtime.MarketDataSnapshotView;
import com.simplematch.marketdataprojection.runtime.PriceLevel;
import com.simplematch.marketdataprojection.unified.source.VerifiedUnifiedSourceBoundary;
import com.simplematch.marketdatastreamer.stream.MarketDataSnapshotPublisher;
import com.simplematch.marketreference.MatchingTopologyProfile;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.springframework.kafka.support.Acknowledgment;

/** Verifies commit-before-ack and optional gRPC fan-out at the unified public Kafka seam. */
class UnifiedMarketDataConsumerTest {
  private static final String SESSION = "2026-08-11-regular";
  private static final String COMMAND_ID = "0198a001-0000-7000-8000-000000000001";
  private static final byte[] EVENT_ID =
      MatchingEventIdentityV1.eventId(SESSION, 0, UUID.fromString(COMMAND_ID), 0);
  private final MarketDataProjectionHandler handler = mock(MarketDataProjectionHandler.class);
  private final MarketDataSnapshotPublisher broadcaster = mock(MarketDataSnapshotPublisher.class);
  private final Acknowledgment acknowledgment = mock(Acknowledgment.class);
  private final VerifiedUnifiedSourceBoundary initialSourceBoundary =
      mock(VerifiedUnifiedSourceBoundary.class);
  private final UnifiedMarketDataConsumer consumer =
      new UnifiedMarketDataConsumer(handler, broadcaster, MatchingTopologyProfile.LOCAL_5_400,
          initialSourceBoundary);

  @Test
  void commitsBeforeFullSnapshotAttemptAndKafkaAcknowledgment() {
    when(handler.project(any(), eq(0), eq(0L)))
        .thenReturn(MarketDataProjectionResult.applied(snapshot()));

    consumer.onMatchingEvent(record(), acknowledgment);

    final InOrder ordered = inOrder(handler, acknowledgment, broadcaster);
    ordered.verify(handler).project(any(), eq(0), eq(0L));
    ordered.verify(broadcaster).publish(any());
    ordered.verify(acknowledgment).acknowledge();
  }

  @Test
  void kafkaAckFailureStillAttemptsCommittedSnapshotForConnectedSubscribers() {
    when(handler.project(any(), eq(0), eq(0L)))
        .thenReturn(MarketDataProjectionResult.applied(snapshot()));
    org.mockito.Mockito.doThrow(new IllegalStateException("offset coordinator unavailable"))
        .when(acknowledgment).acknowledge();

    assertThatThrownBy(() -> consumer.onMatchingEvent(record(), acknowledgment))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("offset coordinator unavailable");

    final InOrder ordered = inOrder(handler, broadcaster, acknowledgment);
    ordered.verify(handler).project(any(), eq(0), eq(0L));
    ordered.verify(broadcaster).publish(any());
    ordered.verify(acknowledgment).acknowledge();
  }

  @Test
  void projectionFailureNeverAcknowledgesAnUncommittedSourceRecord() {
    when(handler.project(any(), eq(0), eq(0L)))
        .thenThrow(new IllegalStateException("postgresql unavailable"));

    assertThatThrownBy(() -> consumer.onMatchingEvent(record(), acknowledgment))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("postgresql unavailable");

    verify(acknowledgment, never()).acknowledge();
    verify(broadcaster, never()).publish(any());
  }

  @Test
  void grpcSinkFailureDoesNotRollbackPostgresOrPreventSourceAcknowledgment() {
    when(handler.project(any(), eq(0), eq(0L)))
        .thenReturn(MarketDataProjectionResult.applied(snapshot()));
    org.mockito.Mockito.doThrow(new IllegalStateException("broken subscriber"))
        .when(broadcaster)
        .publish(any());

    consumer.onMatchingEvent(record(), acknowledgment);

    verify(acknowledgment).acknowledge();
    verify(broadcaster).publish(any());
  }

  @Test
  void exactReplayAcknowledgesWithoutPublishingAnotherSnapshot() {
    when(handler.project(any(), eq(0), eq(0L)))
        .thenReturn(MarketDataProjectionResult.duplicate());

    consumer.onMatchingEvent(record(), acknowledgment);

    verify(acknowledgment).acknowledge();
    verify(broadcaster, never()).publish(any());
  }

  @Test
  void invalidSourceIdentityCannotBeDeadLetteredAndAcknowledged() {
    final ConsumerRecord<byte[], byte[]> invalid =
        new ConsumerRecord<>("matching.events", 0, 0L, new byte[32], record().value());

    assertThatThrownBy(() -> consumer.onMatchingEvent(invalid, acknowledgment))
        .isInstanceOf(IllegalArgumentException.class);

    verify(handler, never()).project(any(), eq(0), eq(0L));
    verify(acknowledgment, never()).acknowledge();
  }

  @Test
  void unsupportedSourcePartitionCannotAdvanceProgress() {
    final ConsumerRecord<byte[], byte[]> invalid =
        new ConsumerRecord<>("matching.events", 5, 0L, EVENT_ID, record().value());

    assertThatThrownBy(() -> consumer.onMatchingEvent(invalid, acknowledgment))
        .isInstanceOf(IllegalArgumentException.class);

    verify(acknowledgment, never()).acknowledge();
  }

  private static MarketDataSnapshotView snapshot() {
    return new MarketDataSnapshotView(
        java.util.HexFormat.of().formatHex(EVENT_ID),
        SESSION,
        "XTAI",
        "2330",
        1L,
        0,
        0L,
        100L,
        Optional.empty(),
        List.of(new PriceLevel(100_000L, 100L)),
        List.of());
  }

  private static ConsumerRecord<byte[], byte[]> record() {
    final MatchingEvent event =
        MatchingEvent.newBuilder()
            .setSchemaVersion(1)
            .setIdentityVersion(1)
            .setEventId(ByteString.copyFrom(EVENT_ID))
            .setTradingSessionId(SESSION)
            .setPartitionId(0)
            .setSourceCommandId(COMMAND_ID)
            .setSourceInputOffset(1L)
            .setOutputIndex(0)
            .setArtifactIdentity(
                ArtifactIdentity.newBuilder()
                    .setTradingDay("2026-08-11")
                    .setContentSha256(
                        "7cd06c51691bcde248e606ed1adfaddc4bd10ece582a6803fd2f04155a032943"))
            .setRoutingAlgorithmVersion("stable-least-loaded-v1")
            .setEventType(MatchingEventType.MATCHING_EVENT_TYPE_ORDER_RESTED)
            .setOrderRested(
                OrderRested.newBuilder()
                    .setOrderId("0198a001-0000-7000-8000-000000000011")
                    .setAccountId("0198a001-0000-7000-8000-0000000000aa")
                    .setInstrument(
                        VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2330"))
                    .setSide(Side.SIDE_BUY)
                    .setLeavesQuantityShares(100L)
                    .setRestingPriceUnits(100_000L))
            .build();
    return new ConsumerRecord<>("matching.events", 0, 0L, EVENT_ID, event.toByteArray());
  }
}
