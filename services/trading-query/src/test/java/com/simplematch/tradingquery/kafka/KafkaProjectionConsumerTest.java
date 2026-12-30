package com.simplematch.tradingquery.kafka;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.google.protobuf.ByteString;
import com.simplematch.config.delivery.KafkaMatchingReadCursor;
import com.simplematch.config.delivery.KafkaMatchingReadCursor.ReadPosition;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventKey;
import com.simplematch.proto.v1.ArtifactIdentity;
import com.simplematch.proto.v1.EventMetadata;
import com.simplematch.proto.v1.Side;
import com.simplematch.proto.v1.VenueInstrument;
import com.simplematch.proto.v1.account.AccountCapacitySnapshot;
import com.simplematch.proto.v1.account.AccountLifecycleEvent;
import com.simplematch.proto.v1.matching.MatchingEvent;
import com.simplematch.proto.v1.matching.MatchingEventType;
import com.simplematch.proto.v1.matching.OrderRested;
import com.simplematch.tradingquery.runtime.ProjectionApplicationService;
import com.simplematch.tradingquery.store.ProjectionSource;
import com.simplematch.tradingquery.store.ProjectionStore;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.UUID;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.Acknowledgment;

class KafkaProjectionConsumerTest {
  private static final String COMMAND_ID = "0198a001-0000-7000-8000-000000000001";
  private static final Clock CLOCK =
      Clock.fixed(Instant.parse("2026-08-11T00:00:00Z"), ZoneOffset.UTC);
  private final KafkaMatchingReadCursor cursor = mock(KafkaMatchingReadCursor.class);
  private final Consumer<?, ?> kafka = mock(Consumer.class);
  private final ReadPosition readPosition = mock(ReadPosition.class);

  @BeforeEach
  void provideVerifiedPosition() {
    when(cursor.positionFor(any(), any())).thenReturn(readPosition);
    when(cursor.partitionCount()).thenReturn(5);
  }

  @Test
  void refusesToProjectWhenMatchingKafkaKeyDoesNotEqualEventIdentity() {
    final ProjectionApplicationService projectionService =
        mock(ProjectionApplicationService.class);
    final ProjectionStore store = mock(ProjectionStore.class);
    final Acknowledgment acknowledgment = mock(Acknowledgment.class);
    final KafkaProjectionConsumer consumer =
        new KafkaProjectionConsumer(projectionService, store, CLOCK, cursor);

    assertThatThrownBy(
            () ->
                consumer.onMatchingEvent(
                    new ConsumerRecord<>(
                        "matching.events", 0, 7L, new byte[32], eventPayload()),
                    acknowledgment, kafka))
        .isInstanceOf(IllegalStateException.class)
        .hasCauseInstanceOf(IllegalArgumentException.class);

    verifyNoInteractions(projectionService, store, acknowledgment);
  }

  @Test
  void rejectsOutOfRangePartitionAtTheAsynchronousConsumerBoundary() {
    final ProjectionApplicationService projectionService =
        mock(ProjectionApplicationService.class);
    final ProjectionStore store = mock(ProjectionStore.class);
    final Acknowledgment acknowledgment = mock(Acknowledgment.class);
    final KafkaProjectionConsumer consumer =
        new KafkaProjectionConsumer(projectionService, store, CLOCK, cursor);
    final int partition = 5;
    final ConsumerRecord<byte[], byte[]> record =
        new ConsumerRecord<>(
            "matching.events", partition, 7L, eventId(), eventPayload(partition));

    assertThatThrownBy(() -> consumer.onMatchingEvent(record, acknowledgment, kafka))
        .isInstanceOf(IllegalStateException.class)
        .hasCauseInstanceOf(IllegalArgumentException.class);
    verifyNoInteractions(projectionService, store, acknowledgment);
  }

  @Test
  void rejectsMalformedAccountCapacityEventBeforeOpeningProjectionTransaction() {
    final ProjectionApplicationService projectionService =
        mock(ProjectionApplicationService.class);
    final ProjectionStore store = mock(ProjectionStore.class);
    final Acknowledgment acknowledgment = mock(Acknowledgment.class);
    final KafkaProjectionConsumer consumer =
        new KafkaProjectionConsumer(projectionService, store, CLOCK, cursor);
    final String accountId = "0198a001-0000-7000-8000-0000000000aa";
    final AccountLifecycleEvent invalidCapacity =
        AccountLifecycleEvent.newBuilder()
            .setMetadata(
                EventMetadata.newBuilder()
                    .setEventId(UUID.randomUUID().toString())
                    .setCreatedAtUnixMs(CLOCK.millis())
                    .setSourceService("account-service"))
            .setAccountId(accountId)
            .setReservedNotionalUnits(1L)
            .setCapacity(
                AccountCapacitySnapshot.newBuilder()
                    .setTradingDay("2026-08-11")
                    .setRevision(0)
                    .setApprovedNotional("10000.0000")
                    .setReservedNotional("0.0000")
                    .setUtilizedNotional("0.0000")
                    .setAvailableNotional("10000.0000"))
            .build();
    final ConsumerRecord<String, byte[]> record =
        new ConsumerRecord<>(
            "account.lifecycle", 0, 3L, accountId, invalidCapacity.toByteArray());

    assertThatThrownBy(() -> consumer.onAccountLifecycle(record, acknowledgment))
        .isInstanceOf(IllegalStateException.class)
        .hasCauseInstanceOf(IllegalArgumentException.class);

    verifyNoInteractions(projectionService, acknowledgment);
    verify(store).markAccountRecoveryRequired(
        new ProjectionSource("account.lifecycle", 0, 3L, CLOCK.millis()));
  }

  private byte[] eventId() {
    return MatchingEventKey.encode(UUID.fromString(COMMAND_ID), 0);
  }

  private byte[] eventPayload() {
    return eventPayload(0);
  }

  private byte[] eventPayload(int partition) {
    return MatchingEvent.newBuilder()
        .setSchemaVersion(1)
        .setEventId(ByteString.copyFrom(eventId()))
        .setTradingSessionId("2026-08-11-regular")
        .setPartitionId(partition)
        .setSourceCommandId(COMMAND_ID)
        .setSourceInputOffset(7L)
        .setOutputIndex(0)
        .setArtifactIdentity(
            ArtifactIdentity.newBuilder()
                .setTradingDay("2026-08-11")
                .setContentSha256(
                    "559b20a59b27576d983eb1b45737f9714c9a3b21f44c2bfb119cf0190f12a2e2"))
        .setRoutingAlgorithmVersion("stable-least-loaded-v1")
        .setEventType(MatchingEventType.MATCHING_EVENT_TYPE_ORDER_RESTED)
        .setOrderRested(
            OrderRested.newBuilder()
                .setOrderId("0198a001-0000-7000-8000-000000000011")
                .setAccountId("0198a001-0000-7000-8000-0000000000aa")
                .setInstrument(VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2330"))
                .setSide(Side.SIDE_BUY)
                .setLeavesQuantityShares(100L)
                .setRestingPriceUnits(1_000_000L))
        .build()
        .toByteArray();
  }
}
