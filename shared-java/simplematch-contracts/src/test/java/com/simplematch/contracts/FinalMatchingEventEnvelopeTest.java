package com.simplematch.contracts;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.protobuf.ByteString;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventTransportValidator;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventFixtures;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventKey;
import com.simplematch.proto.v1.CancellationReason;
import com.simplematch.proto.v1.VenueInstrument;
import com.simplematch.proto.v1.matching.MatchingEvent;
import com.simplematch.proto.v1.matching.MatchingEventType;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Verifies final Matching Event envelope validation and transport constraints. */
class FinalMatchingEventEnvelopeTest {

  @ParameterizedTest
  @CsvSource({"XTAI,A", "ROCO,A", "XTAI,ABCDEFGHIJKL", "ROCO,ABCDEFGHIJKL"})
  void acceptsCanonicalInstrumentsForEveryFinalEvent(String venueMic, String symbol) {
    for (MatchingEvent event : MatchingEventFixtures.allFinalEvents()) {
      final byte[] raw = eventWithInstrument(event, venueMic, symbol);
      assertDoesNotThrow(
          () -> FinalMatchingEventEnvelope.parse(raw), event.getEventType().name());
    }
  }

  @ParameterizedTest
  @CsvSource({
    "XTAI,abc", "XTAI,a-b", "XTAI,''", "XTAI,' '", "XTAI,ABCDEFGHIJKLM",
    "XXXX,2330", "xtai,2330", "'',2330", "' ',2330"
  })
  void rejectsNonCanonicalInstrumentsForEveryFinalEvent(String venueMic, String symbol) {
    for (MatchingEvent event : MatchingEventFixtures.allFinalEvents()) {
      final byte[] raw = eventWithInstrument(event, venueMic, symbol);
      assertThrows(
          IllegalArgumentException.class,
          () -> FinalMatchingEventEnvelope.parse(raw),
          event.getEventType().name());
    }
  }

  @Test
  void parsesEveryFinalEventAndComputesRawValueHash() throws Exception {
    for (MatchingEvent expected : MatchingEventFixtures.allFinalEvents()) {
      final byte[] raw = expected.toByteArray();
      final FinalMatchingEventEnvelope envelope = FinalMatchingEventEnvelope.parse(raw);

      assertEquals(expected.getEventType(), envelope.event().getEventType());
      assertEquals(20, envelope.eventIdBytes().length);
      assertEquals(raw.length, envelope.rawValue().length);
      assertArrayEquals(FinalMatchingEventEnvelope.sha256(raw), envelope.payloadSha256());
    }
  }

  @Test
  void validatesKafkaKeyAndPartitionFromTheValidatedEnvelope() throws Exception {
    final FinalMatchingEventEnvelope envelope =
        FinalMatchingEventEnvelope.parse(MatchingEventFixtures.tradeExecuted().toByteArray());

    assertDoesNotThrow(
        () -> FinalMatchingEventTransportValidator.requireKafkaRecord(
            envelope.eventIdBytes(), envelope.event().getPartitionId(), envelope));
    assertThrows(
        IllegalArgumentException.class,
        () -> FinalMatchingEventTransportValidator.requireKafkaRecord(
            new byte[20], envelope.event().getPartitionId(), envelope));
    assertThrows(
        IllegalArgumentException.class,
        () -> FinalMatchingEventTransportValidator.requireKafkaRecord(
            envelope.eventIdBytes(), envelope.event().getPartitionId() + 1, envelope));
  }

  @ParameterizedTest
  @CsvSource({"5,4,true", "5,5,false", "5,14,false", "15,14,true"})
  void requiresTransportPartitionWithinTheSelectedTopology(
      int selectedPartitionCount, int partition, boolean accepted) throws Exception {
    final MatchingEvent original = MatchingEventFixtures.orderRested();
    final byte[] eventId =
        MatchingEventKey.encode(
            UUID.fromString(original.getSourceCommandId()),
            original.getOutputIndex());
    final MatchingEvent event =
        original.toBuilder()
            .setPartitionId(partition)
            .setEventId(ByteString.copyFrom(eventId))
            .build();
    final FinalMatchingEventEnvelope envelope =
        FinalMatchingEventEnvelope.parse(event.toByteArray());
    if (accepted) {
      assertDoesNotThrow(
          () -> FinalMatchingEventTransportValidator.requireKafkaRecord(
              eventId, partition, envelope, selectedPartitionCount));
    } else {
      assertThrows(
          IllegalArgumentException.class,
          () -> FinalMatchingEventTransportValidator.requireKafkaRecord(
              eventId, partition, envelope, selectedPartitionCount));
    }
  }

  @Test
  void refusesUnsupportedSelectedPartitionCounts() throws Exception {
    final FinalMatchingEventEnvelope envelope =
        FinalMatchingEventEnvelope.parse(MatchingEventFixtures.orderRested().toByteArray());

    assertThrows(
        IllegalArgumentException.class,
        () -> FinalMatchingEventTransportValidator.requireKafkaRecord(
            envelope.eventIdBytes(), envelope.event().getPartitionId(), envelope, 6));
    assertDoesNotThrow(
        () -> FinalMatchingEventTransportValidator.requireKafkaRecord(
            envelope.eventIdBytes(), envelope.event().getPartitionId(), envelope, 15));
  }

  @ParameterizedTest
  @CsvSource({"15", "16"})
  void rejectsUnsupportedPartitionsEvenWithValidDeterministicEventIds(int partition) {
    final MatchingEvent original = MatchingEventFixtures.orderRested();
    final byte[] eventId = MatchingEventKey.encode(
        UUID.fromString(original.getSourceCommandId()), original.getOutputIndex());
    final MatchingEvent invalid = original.toBuilder()
        .setPartitionId(partition)
        .setEventId(ByteString.copyFrom(eventId))
        .build();
    assertThrows(
        IllegalArgumentException.class,
        () -> FinalMatchingEventEnvelope.parse(invalid.toByteArray()));
  }

  @Test
  void rejectsAnEventWhoseTypeDoesNotMatchItsPayload() {
    final MatchingEvent event = MatchingEventFixtures.tradeExecuted();
    final byte[] invalid =
        event.toBuilder()
            .setEventType(MatchingEventType.MATCHING_EVENT_TYPE_ORDER_RESTED)
            .setOrderRested(event.getOrderRested())
            .build()
            .toByteArray();

    assertThrows(
        IllegalArgumentException.class,
        () -> FinalMatchingEventEnvelope.parse(invalid));
  }

  @Test
  void rejectsTerminalEventsWithUnrecognizedOrMismatchedCancellationReasons() {
    final MatchingEvent cancelled = MatchingEventFixtures.orderCancelled();
    final MatchingEvent expired = MatchingEventFixtures.orderExpired();

    assertThrows(
        IllegalArgumentException.class,
        () -> FinalMatchingEventEnvelope.parse(
            cancelled.toBuilder()
                .setOrderCancelled(
                    cancelled.getOrderCancelled().toBuilder()
                        .setReason(CancellationReason.CANCELLATION_REASON_SESSION_EXPIRED))
                .build()
                .toByteArray()));
    assertThrows(
        IllegalArgumentException.class,
        () -> FinalMatchingEventEnvelope.parse(
            cancelled.toBuilder()
                .setOrderCancelled(
                    cancelled.getOrderCancelled().toBuilder().setReasonValue(999))
                .build()
                .toByteArray()));
    for (CancellationReason reason : new CancellationReason[] {
      CancellationReason.CANCELLATION_REASON_UNSPECIFIED,
      CancellationReason.CANCELLATION_REASON_USER_REQUEST,
      CancellationReason.CANCELLATION_REASON_IOC_REMAINDER,
      CancellationReason.CANCELLATION_REASON_FOK_NOT_FILLED
    }) {
      assertThrows(
          IllegalArgumentException.class,
          () -> FinalMatchingEventEnvelope.parse(
              expired.toBuilder()
                  .setOrderExpired(expired.getOrderExpired().toBuilder().setReason(reason))
                  .build()
                  .toByteArray()),
          reason.name());
    }
    assertThrows(
        IllegalArgumentException.class,
        () -> FinalMatchingEventEnvelope.parse(
            expired.toBuilder()
                .setOrderExpired(expired.getOrderExpired().toBuilder().setReasonValue(999))
                .build()
                .toByteArray()));
  }

  @Test
  void requiresNonNegativeExecutedAtUnixMsPresenceOnTradeExecuted() throws Exception {
    final MatchingEvent trade = MatchingEventFixtures.tradeExecuted();
    final byte[] missing = trade.toBuilder()
        .setTradeExecuted(trade.getTradeExecuted().toBuilder().clearExecutedAtUnixMs())
        .build()
        .toByteArray();
    final byte[] negative = trade.toBuilder()
        .setTradeExecuted(trade.getTradeExecuted().toBuilder().setExecutedAtUnixMs(-1L))
        .build()
        .toByteArray();
    final byte[] epochZero = trade.toBuilder()
        .setTradeExecuted(trade.getTradeExecuted().toBuilder().setExecutedAtUnixMs(0L))
        .build()
        .toByteArray();

    assertThrows(IllegalArgumentException.class, () -> FinalMatchingEventEnvelope.parse(missing));
    assertThrows(IllegalArgumentException.class, () -> FinalMatchingEventEnvelope.parse(negative));
    final FinalMatchingEventEnvelope parsedZero = FinalMatchingEventEnvelope.parse(epochZero);
    assertEquals(0L, parsedZero.event().getTradeExecuted().getExecutedAtUnixMs());
  }

  private static byte[] eventWithInstrument(
      MatchingEvent event, String venueMic, String symbol) {
    final VenueInstrument instrument =
        VenueInstrument.newBuilder().setVenueMic(venueMic).setSymbol(symbol).build();
    final MatchingEvent.Builder builder = event.toBuilder();
    switch (event.getEventCase()) {
      case ORDER_RESTED -> builder.setOrderRested(
          event.getOrderRested().toBuilder().setInstrument(instrument));
      case TRADE_EXECUTED -> builder.setTradeExecuted(
          event.getTradeExecuted().toBuilder().setInstrument(instrument));
      case ORDER_CANCELLED -> builder.setOrderCancelled(
          event.getOrderCancelled().toBuilder().setInstrument(instrument));
      case ORDER_EXPIRED -> builder.setOrderExpired(
          event.getOrderExpired().toBuilder().setInstrument(instrument));
      default -> throw new IllegalArgumentException("fixture requires a final event payload");
    }
    return builder.build().toByteArray();
  }
}
