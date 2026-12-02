package com.simplematch.marketdataprojection.unified.source;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventTransportValidator;
import com.simplematch.marketdataprojection.store.JdbcUnifiedMarketDataProjectionStore.SourceCheckpoint;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.IntFunction;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;

/** Audits the entire retained Local event journal before discarding a durable projection. */
public final class UnifiedRetainedEventHistoryVerifier {
  private static final String TOPIC = "matching.events";
  private static final int PARTITIONS = 5;
  private static final Duration BROKER_TIMEOUT = Duration.ofSeconds(10);

  /** One verified physical Kafka event whose business mutation can be dry-run transactionally. */
  public record VerifiedRecord(FinalMatchingEventEnvelope envelope, int partition, long offset) {}

  /** Requires contiguous and valid source records up to independently captured high watermarks. */
  public void verify(
      Consumer<Object, Object> consumer, VerifiedUnifiedSourceBoundary sourceBoundary) {
    verify(consumer, sourceBoundary,
        ignored -> new SourceCheckpoint(0L,
            ByteString.copyFrom(UnifiedSourceHistoryFingerprint.empty())));
  }

  /** Reconciles every retained source byte against PostgreSQL's durable prefix fingerprint. */
  public void verify(
      Consumer<Object, Object> consumer, VerifiedUnifiedSourceBoundary sourceBoundary,
      IntFunction<SourceCheckpoint> durableCheckpoint) {
    verify(consumer, sourceBoundary, durableCheckpoint, ignored -> {});
  }

  /** Also applies a caller-supplied semantic replay check before any durable generation reset. */
  public void verify(
      Consumer<Object, Object> consumer, VerifiedUnifiedSourceBoundary sourceBoundary,
      IntFunction<SourceCheckpoint> durableCheckpoint,
      java.util.function.Consumer<VerifiedRecord> replay) {
    Objects.requireNonNull(consumer, "consumer");
    Objects.requireNonNull(sourceBoundary, "sourceBoundary");
    Objects.requireNonNull(durableCheckpoint, "durableCheckpoint");
    Objects.requireNonNull(replay, "replay");
    final List<TopicPartition> partitions = new ArrayList<>(PARTITIONS);
    final Map<TopicPartition, Long> positions = new HashMap<>(PARTITIONS);
    final Map<TopicPartition, SourcePrefix> fingerprints = new HashMap<>(PARTITIONS);
    final Map<TopicPartition, SourceCheckpoint> checkpoints = new HashMap<>(PARTITIONS);
    for (int id = 0; id < PARTITIONS; id++) {
      final TopicPartition partition = new TopicPartition(TOPIC, id);
      partitions.add(partition);
      positions.put(partition, 0L);
      fingerprints.put(partition, new SourcePrefix());
      checkpoints.put(partition, Objects.requireNonNull(durableCheckpoint.apply(id)));
    }
    consumer.assign(partitions);
    final Map<TopicPartition, Long> highWatermarks =
        consumer.endOffsets(partitions, BROKER_TIMEOUT);
    requireInitialOffsets(consumer, partitions);
    for (TopicPartition partition : partitions) {
      requireHighWatermark(highWatermarks.get(partition), checkpoints.get(partition));
      consumer.seek(partition, 0L);
    }
    while (hasUnreadEvents(positions, highWatermarks)) {
      final var records = consumer.poll(BROKER_TIMEOUT);
      if (records.isEmpty()) {
        throw new IllegalStateException(
            "Kafka consumer returned no records before reaching the captured end offsets");
      }
      for (ConsumerRecord<Object, Object> record : records) {
        advanceRecord(
            record, positions, fingerprints, checkpoints, highWatermarks, sourceBoundary, replay);
      }
    }
    requireInitialOffsets(consumer, partitions);
  }

  private static void requireHighWatermark(Long end, SourceCheckpoint checkpoint) {
    if (end == null || end < 0L || checkpoint.expectedNext() > end) {
      throw new IllegalStateException(
          "Kafka end offset is missing, negative, or behind the PostgreSQL checkpoint");
    }
  }

  private static void advanceRecord(
      ConsumerRecord<Object, Object> record,
      Map<TopicPartition, Long> positions,
      Map<TopicPartition, SourcePrefix> fingerprints,
      Map<TopicPartition, SourceCheckpoint> checkpoints,
      Map<TopicPartition, Long> highWatermarks,
      VerifiedUnifiedSourceBoundary sourceBoundary,
      java.util.function.Consumer<VerifiedRecord> replay) {
    final TopicPartition partition = new TopicPartition(record.topic(), record.partition());
    final Long expected = positions.get(partition);
    final Long end = highWatermarks.get(partition);
    if (expected == null || end == null) {
      throw new IllegalStateException(
          "The Kafka record partition is not tracked, or the captured end offset is missing");
    }
    if (expected >= end) {
      return;
    }
    if (record.offset() != expected) {
      throw new IllegalStateException(
          "Unified retained event offset gap at partition " + partition.partition());
    }
    final FinalMatchingEventEnvelope verified = verifyRecord(record, sourceBoundary);
    final long nextOffset = Math.addExact(expected, 1L);
    final SourceCheckpoint checkpoint = checkpoints.get(partition);
    fingerprints.get(partition).advance(verified);
    fingerprints.get(partition).requireMatches(partition, nextOffset, checkpoint);
    replay.accept(new VerifiedRecord(verified, record.partition(), record.offset()));
    positions.put(partition, nextOffset);
  }

  private static final class SourcePrefix {
    private byte[] prefix = UnifiedSourceHistoryFingerprint.empty();
    private byte[] provenance = UnifiedSourceHistoryFingerprint.empty();

    private void advance(FinalMatchingEventEnvelope event) {
      prefix = UnifiedSourceHistoryFingerprint.advance(
          prefix, event.eventIdBytes(), event.payloadSha256());
      provenance = UnifiedSourceHistoryFingerprint.advanceWithSourceInputOffset(
          provenance, event.eventIdBytes(), event.payloadSha256(),
          event.event().getSourceInputOffset());
    }

    private void requireMatches(TopicPartition partition, long nextOffset,
        SourceCheckpoint checkpoint) {
      if (nextOffset != checkpoint.expectedNext()) {
        return;
      }
      if (!Arrays.equals(prefix, checkpoint.prefixSha256().toByteArray())) {
        throw new IllegalStateException(
            "Unified retained source differs from committed PostgreSQL prefix at " + partition);
      }
      if (!checkpoint.sourceProvenanceSha256().isEmpty()
          && !Arrays.equals(provenance, checkpoint.sourceProvenanceSha256().toByteArray())) {
        throw new IllegalStateException(
            "Unified retained source provenance differs from PostgreSQL Inbox at " + partition);
      }
    }
  }

  private static boolean hasUnreadEvents(
      Map<TopicPartition, Long> positions, Map<TopicPartition, Long> highWatermarks) {
    for (Map.Entry<TopicPartition, Long> entry : positions.entrySet()) {
      if (entry.getValue() < highWatermarks.get(entry.getKey())) {
        return true;
      }
    }
    return false;
  }

  private static void requireInitialOffsets(
      Consumer<Object, Object> consumer, List<TopicPartition> partitions) {
    final Map<TopicPartition, Long> initial =
        consumer.beginningOffsets(partitions, BROKER_TIMEOUT);
    for (TopicPartition partition : partitions) {
      if (!Long.valueOf(0L).equals(initial.get(partition))) {
        throw new IllegalStateException(
            "matching.events partition " + partition.partition()
                + " lacks complete retained history from offset 0");
      }
    }
  }

  private static FinalMatchingEventEnvelope verifyRecord(
      ConsumerRecord<Object, Object> record, VerifiedUnifiedSourceBoundary sourceBoundary) {
    if (!(record.key() instanceof byte[] key) || !(record.value() instanceof byte[] payload)) {
      throw new IllegalStateException("Unified retained source requires raw Kafka record bytes");
    }
    try {
      final FinalMatchingEventEnvelope envelope = FinalMatchingEventEnvelope.parse(payload);
      FinalMatchingEventTransportValidator.requireKafkaRecord(
          key, record.partition(), envelope, PARTITIONS);
      sourceBoundary.requireEvent(envelope);
      return envelope;
    } catch (InvalidProtocolBufferException | IllegalArgumentException invalid) {
      throw new IllegalStateException(
          "Unified retained source event has invalid transport or identity", invalid);
    }
  }
}
