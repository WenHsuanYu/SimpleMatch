package com.simplematch.marketdatastreamer.stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.simplematch.contracts.DeterministicTextIdentity;
import com.simplematch.contracts.marketdata.runtime.v1.MarketDataSnapshot;
import com.simplematch.marketdatastreamer.stream.MarketDataSnapshotAcceptanceService.Outcome;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.Acknowledgment;

class MarketDataSnapshotKafkaConsumerTest {
  @Test
  void skipsDuplicateAndStaleSnapshotsWhileAcceptingSequenceGaps() {
    final List<MarketDataSnapshot> published = new ArrayList<>();
    final Acknowledgment acknowledgment = mock(Acknowledgment.class);
    final MarketDataSnapshotAcceptanceService acceptance =
        mock(MarketDataSnapshotAcceptanceService.class);
    final MarketDataSnapshotKafkaConsumer consumer =
        new MarketDataSnapshotKafkaConsumer(published::add, acceptance);
    final MarketDataSnapshot first = snapshot(2, 2);
    final MarketDataSnapshot stale = snapshot(1, 1);
    final MarketDataSnapshot newer = snapshot(5, 5);
    when(acceptance.accept(first, first.toByteArray()))
        .thenReturn(Outcome.ACCEPTED, Outcome.DUPLICATE);
    when(acceptance.accept(stale, stale.toByteArray())).thenReturn(Outcome.STALE);
    when(acceptance.accept(newer, newer.toByteArray())).thenReturn(Outcome.ACCEPTED);

    consumer.accept(record(first), acknowledgment);
    consumer.accept(record(first), acknowledgment);
    consumer.accept(record(stale), acknowledgment);
    consumer.accept(record(newer), acknowledgment);

    assertThat(published).containsExactly(first, newer);
    verify(acknowledgment, times(4)).acknowledge();
  }

  @Test
  void publishesCompleteSnapshotsBeforeAcknowledgingTheSourceRecord() {
    final List<MarketDataSnapshot> published = new ArrayList<>();
    final Acknowledgment acknowledgment = mock(Acknowledgment.class);
    final MarketDataSnapshot snapshot = snapshot(1, 1);
    final MarketDataSnapshotAcceptanceService acceptance =
        mock(MarketDataSnapshotAcceptanceService.class);
    when(acceptance.accept(snapshot, snapshot.toByteArray())).thenReturn(Outcome.ACCEPTED);

    new MarketDataSnapshotKafkaConsumer(
            accepted -> {
              verify(acceptance).accept(snapshot, snapshot.toByteArray());
              verifyNoInteractions(acknowledgment);
              published.add(accepted);
            },
            acceptance)
        .accept(record(snapshot), acknowledgment);

    assertThat(published).containsExactly(snapshot);
    verify(acknowledgment).acknowledge();
  }

  @Test
  void acknowledgesInvalidSnapshotsWithoutCallingThePublisher() {
    final List<MarketDataSnapshot> published = new ArrayList<>();
    final Acknowledgment acknowledgment = mock(Acknowledgment.class);
    final MarketDataSnapshotAcceptanceService acceptance =
        mock(MarketDataSnapshotAcceptanceService.class);

    new MarketDataSnapshotKafkaConsumer(published::add, acceptance)
        .accept(
            new ConsumerRecord<>("marketdata.events", 0, 4L, "XTAI:2330", new byte[] {1, 2, 3}),
            acknowledgment);

    assertThat(published).isEmpty();
    verifyNoInteractions(acceptance);
    verify(acknowledgment).acknowledge();
  }

  @Test
  void acknowledgesInvalidWireIdentityWithoutAttemptingPersistence() {
    final MarketDataSnapshotAcceptanceService acceptance =
        mock(MarketDataSnapshotAcceptanceService.class);
    final MarketDataSnapshotPublisher publisher = mock(MarketDataSnapshotPublisher.class);
    final Acknowledgment acknowledgment = mock(Acknowledgment.class);
    final MarketDataSnapshotKafkaConsumer consumer =
        new MarketDataSnapshotKafkaConsumer(publisher, acceptance);
    final MarketDataSnapshot valid = snapshot(1, 1);

    consumer.accept(record(valid.toBuilder().setEventId("invalid").build()), acknowledgment);
    consumer.accept(record(valid.toBuilder().setInstrumentSequence(0).build()), acknowledgment);
    consumer.accept(record(valid.toBuilder().setIsSnapshot(false).build()), acknowledgment);
    consumer.accept(
        new ConsumerRecord<>("marketdata.events", 0, 4L, "XTAI:2317", valid.toByteArray()),
        acknowledgment);

    verifyNoInteractions(acceptance, publisher);
    verify(acknowledgment, times(4)).acknowledge();
  }

  @Test
  void doesNotAcknowledgeOrPublishWhenPersistenceThrowsIllegalArgumentException() {
    final MarketDataSnapshotAcceptanceService acceptance =
        mock(MarketDataSnapshotAcceptanceService.class);
    final MarketDataSnapshotPublisher publisher = mock(MarketDataSnapshotPublisher.class);
    final Acknowledgment acknowledgment = mock(Acknowledgment.class);
    final MarketDataSnapshot snapshot = snapshot(1, 1);
    when(acceptance.accept(snapshot, snapshot.toByteArray()))
        .thenThrow(new IllegalArgumentException("storage failure"));
    final MarketDataSnapshotKafkaConsumer consumer =
        new MarketDataSnapshotKafkaConsumer(publisher, acceptance);

    assertThatThrownBy(() -> consumer.accept(record(snapshot), acknowledgment))
        .isInstanceOf(IllegalArgumentException.class);

    verifyNoInteractions(publisher, acknowledgment);
  }

  @Test
  void acknowledgesConflictingSnapshotWithoutPublishingIt() {
    final MarketDataSnapshotAcceptanceService acceptance =
        mock(MarketDataSnapshotAcceptanceService.class);
    final MarketDataSnapshotPublisher publisher = mock(MarketDataSnapshotPublisher.class);
    final Acknowledgment acknowledgment = mock(Acknowledgment.class);
    final MarketDataSnapshot snapshot = snapshot(1, 1);
    when(acceptance.accept(snapshot, snapshot.toByteArray())).thenReturn(Outcome.CONFLICT);

    new MarketDataSnapshotKafkaConsumer(publisher, acceptance)
        .accept(record(snapshot), acknowledgment);

    verifyNoInteractions(publisher);
    verify(acknowledgment).acknowledge();
  }

  private static ConsumerRecord<String, byte[]> record(MarketDataSnapshot snapshot) {
    return new ConsumerRecord<>("marketdata.events", 0, 4L, "XTAI:2330", snapshot.toByteArray());
  }

  private static MarketDataSnapshot snapshot(long sequence, long sourceOffset) {
    final String source = HexFormat.of().toHexDigits(sourceOffset).repeat(4);
    final String eventId = HexFormat.of().formatHex(
        DeterministicTextIdentity.sha256("market-data-snapshot-v1", source, "XTAI", "2330"));
    return MarketDataSnapshot.newBuilder()
        .setSchemaVersion(1)
        .setEventId(eventId)
        .setSourceMatchingEventId(source)
        .setTradingSessionId("2026-08-17-regular")
        .setVenueMic("XTAI")
        .setSymbol("2330")
        .setInstrumentSequence(sequence)
        .setSourceKafkaOffset(sourceOffset)
        .setGeneratedAtUnixMs(100)
        .setIsSnapshot(true)
        .build();
  }
}
