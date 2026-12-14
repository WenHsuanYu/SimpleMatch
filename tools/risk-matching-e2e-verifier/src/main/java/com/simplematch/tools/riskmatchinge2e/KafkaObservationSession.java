package com.simplematch.tools.riskmatchinge2e;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * Provides bounded Kafka state observations for critical-consumer certification.
 *
 * <p>The interface deliberately hides Kafka client lifecycle, metadata discovery, consumer-group
 * lookup, and result normalization. Callers request bounded state snapshots and exact payload
 * evidence required by the certification protocol.
 */
public interface KafkaObservationSession extends AutoCloseable {
  int LOCAL_PARTITION_COUNT = 5;

  /** Captures current log-end positions for matching.commands and matching.events. */
  LogEndPositions captureLogEndPositions();

  /** Captures durable matching.commands positions for all Matching consumer groups. */
  MatchingCommittedPositions captureMatchingCommittedPositions();

  /** No authoritative position is currently available; never a successful snapshot. */
  final class StablePositionsUnavailable extends IllegalStateException {
    StablePositionsUnavailable(String message) {
      super(message);
    }
  }

  /** Verifies the exact Close Barrier payload inside each frozen command offset range. */
  CloseBarrierEvidence verifyCloseBarriers(CloseBarrierExpectation expectation);

  /**
   * Reads one bounded Local matching.events page without committing Kafka offsets.
   *
   * <p>Optional for legacy observation sessions. An unsupported implementation must reject the
   * request rather than silently returning an incomplete history.
   *
   * @param request the exact source range and bounded page size
   * @return a read-committed source page and the next physical scan position
   * @throws UnsupportedOperationException if the session has no raw source reader
   */
  default RawEventPage captureRawEventPage(RawEventPageRequest request) {
    throw new UnsupportedOperationException(
        "This Kafka observation session does not support physical source pages");
  }

  /**
   * Independently proves the five retained Local matching.commands offset-zero Open Barriers.
   *
   * <p>Optional for existing observers. Unsupported sessions fail closed; this is intentionally
   * not inferred from log-end positions or from the existing terminal Close Barrier proof.
   */
  default InitialOpenBarrierEvidence verifyInitialOpenBarriers() {
    throw new UnsupportedOperationException(
        "This Kafka observation session does not support initial Open Barrier proof");
  }

  /** Closes the underlying Kafka resources. */
  @Override
  void close();

  /** One topic partition and its current log-end offset. */
  record PartitionEndOffset(int partition, long offset) {
    public PartitionEndOffset {
      requirePartition(partition);
      if (offset < 0) {
        throw new IllegalArgumentException("offset must not be negative");
      }
    }
  }

  /** One topic partition and its durable consumer-group position. */
  record PartitionCommittedOffset(int partition, long committedOffset) {
    public PartitionCommittedOffset {
      requirePartition(partition);
      if (committedOffset < 0) {
        throw new IllegalArgumentException("committed offset must not be negative");
      }
    }
  }

  /** Complete log-end positions for the single five-partition topology. */
  record TopicEndPositions(String topic, List<PartitionEndOffset> partitions) {
    public TopicEndPositions {
      topic = requireText(topic, "topic");
      partitions = List.copyOf(Objects.requireNonNull(partitions, "partitions are required"));
      requireCompletePartitionSet(
          partitions.stream().map(PartitionEndOffset::partition).toList(), topic);
    }

    Map<Integer, Long> offsetMap() {
      return partitions.stream().collect(Collectors.toUnmodifiableMap(
          PartitionEndOffset::partition, PartitionEndOffset::offset));
    }
  }

  /** Log-end positions for both Kafka journals used by the observation window. */
  record LogEndPositions(TopicEndPositions matchingCommands, TopicEndPositions matchingEvents,
      String matchingEventsTopicId) {
    public LogEndPositions {
      Objects.requireNonNull(matchingCommands, "matching.commands positions are required");
      Objects.requireNonNull(matchingEvents, "matching.events positions are required");
      matchingEventsTopicId = requireText(matchingEventsTopicId, "matching.events topic ID");
    }
  }

  /** Durable Matching positions for matching.commands. */
  record MatchingCommittedPositions(
      String topic, List<PartitionCommittedOffset> partitions) {
    public MatchingCommittedPositions {
      topic = requireText(topic, "topic");
      partitions = List.copyOf(Objects.requireNonNull(partitions, "partitions are required"));
      requireCompletePartitionSet(
          partitions.stream().map(PartitionCommittedOffset::partition).toList(), topic);
    }
  }

  /** Expected session identity and immutable observation boundaries for Close Barriers. */
  record CloseBarrierExpectation(
      String tradingSessionId,
      String tradingDay,
      String artifactContentSha256,
      String routingAlgorithmVersion,
      TopicEndPositions before,
      TopicEndPositions after) {
    public CloseBarrierExpectation {
      tradingSessionId = requireText(tradingSessionId, "trading session id");
      tradingDay = requireText(tradingDay, "trading day");
      artifactContentSha256 =
          requireText(artifactContentSha256, "artifact content sha256");
      routingAlgorithmVersion =
          requireText(routingAlgorithmVersion, "routing algorithm version");
      Objects.requireNonNull(before, "baseline positions are required");
      Objects.requireNonNull(after, "terminal positions are required");
      if (!before.topic().equals(after.topic())) {
        throw new IllegalArgumentException("offset boundaries must use the same topic");
      }
      if (before.partitions().size() != after.partitions().size()) {
        throw new IllegalArgumentException(
            "Close Barrier boundaries have different partition counts");
      }
      for (int partition = 0; partition < before.partitions().size(); partition++) {
        final long baseline = before.partitions().get(partition).offset();
        final long terminal = after.partitions().get(partition).offset();
        if (terminal != baseline + 1) {
          throw new IllegalArgumentException(
              "Each Close Barrier offset range must advance by exactly one");
        }
      }
    }
  }

  /** Decoded physical Close Barrier identities retained as certification evidence. */
  record CloseBarrierEvidence(String topic, List<CloseBarrierRecord> records) {
    public CloseBarrierEvidence {
      topic = requireText(topic, "topic");
      records = List.copyOf(Objects.requireNonNull(records, "records are required"));
      requireCompletePartitionSet(
          records.stream().map(CloseBarrierRecord::partition).toList(), topic);
    }
  }

  /** One decoded Close Barrier and its physical Kafka location. */
  record CloseBarrierRecord(int partition, long offset, String commandId) {
    public CloseBarrierRecord {
      requirePartition(partition);
      if (offset < 0) {
        throw new IllegalArgumentException("offset must not be negative");
      }
      commandId = requireText(commandId, "command id");
    }
  }

  /** Exactly five independently decoded physical Local offset-zero Open Barrier records. */
  record InitialOpenBarrierEvidence(String topic, List<InitialOpenBarrierRecord> records) {
    public InitialOpenBarrierEvidence {
      if (!"matching.commands".equals(topic)) {
        throw new IllegalArgumentException("initial Open Barrier topic must be matching.commands");
      }
      records = List.copyOf(Objects.requireNonNull(records, "initial Open Barriers are required"));
      if (records.size() != LOCAL_PARTITION_COUNT) {
        throw new IllegalArgumentException("initial Open Barrier proof requires five partitions");
      }
      for (int partition = 0; partition < LOCAL_PARTITION_COUNT; partition++) {
        if (records.get(partition).partition() != partition
            || records.get(partition).offset() != 0) {
          throw new IllegalArgumentException(
              "initial Open Barrier records must cover ordered offsets zero");
        }
      }
    }
  }

  /** Immutable Kafka key, raw-value hash, and decoded header/Open Barrier identity. */
  record InitialOpenBarrierRecord(
      int partition, long offset, String recordKey, String commandId,
      String tradingSessionId, String tradingDay, String artifactContentSha256,
      String routingAlgorithmVersion, String matchingImageDigest, int schemaVersion,
      int eventSchemaVersion, int eventIdentityVersion, int expectedPartitionCount,
      String payloadSha256) {
    public InitialOpenBarrierRecord {
      if (partition < 0 || partition >= LOCAL_PARTITION_COUNT || offset != 0) {
        throw new IllegalArgumentException("invalid initial Open Barrier physical location");
      }
      recordKey = requireText(recordKey, "Kafka record key");
      commandId = requireText(commandId, "command id");
      tradingSessionId = requireText(tradingSessionId, "trading session id");
      tradingDay = requireText(tradingDay, "trading day");
      artifactContentSha256 = requireText(artifactContentSha256, "artifact content sha256");
      routingAlgorithmVersion = requireText(routingAlgorithmVersion, "routing algorithm version");
      matchingImageDigest = requireText(matchingImageDigest, "Matching image digest");
      if (!hexDigest(payloadSha256)) {
        throw new IllegalArgumentException("invalid initial Open Barrier payload sha256");
      }
    }
  }

  /** Caller-frozen, end-exclusive Local source range; each response contains at most 128 rows. */
  record RawEventPageRequest(int partition, long startOffset, long endOffset, int maxRecords) {
    public RawEventPageRequest {
      if (partition < 0 || partition >= LOCAL_PARTITION_COUNT || startOffset < 0
          || endOffset < startOffset || maxRecords < 1 || maxRecords > 128) {
        throw new IllegalArgumentException(
            "invalid Local matching.events page bounds or maxRecords");
      }
    }
  }

  /** Exact physical Kafka source identity, including the hash of the original value bytes. */
  record RawEventRecord(int partition, long offset, String recordKeyHex, String eventIdHex,
      String payloadSha256, long sourceInputOffset) {
    public RawEventRecord {
      if (partition < 0 || partition >= LOCAL_PARTITION_COUNT
          || offset < 0 || sourceInputOffset < 0
          || !hexDigest(recordKeyHex) || !hexDigest(eventIdHex)
          || !hexDigest(payloadSha256)) {
        throw new IllegalArgumentException("invalid physical matching.events record identity");
      }
    }
  }

  /** Visible records and the next physical scan position within the frozen range. */
  record RawEventPage(String topic, int partition, long startOffset, long endOffset,
      long nextOffset, List<RawEventRecord> records) {
    public RawEventPage {
      if (!"matching.events".equals(topic) || partition < 0
          || partition >= LOCAL_PARTITION_COUNT || startOffset < 0
          || endOffset < startOffset || nextOffset < startOffset || nextOffset > endOffset) {
        throw new IllegalArgumentException("invalid matching.events physical page boundary");
      }
      records = List.copyOf(Objects.requireNonNull(records, "source records are required"));
      if (records.size() > 128 || (startOffset < endOffset && nextOffset == startOffset)
          || (nextOffset < endOffset && (records.isEmpty()
              || records.getLast().offset() != nextOffset - 1L))) {
        throw new IllegalArgumentException(
            "invalid matching.events visible page size or scan progress");
      }
      long previousOffset = startOffset - 1L;
      for (RawEventRecord record : records) {
        if (record.partition() != partition
            || record.offset() <= previousOffset || record.offset() >= nextOffset) {
          throw new IllegalArgumentException(
              "The matching.events page contains a record with an unexpected partition or offset");
        }
        previousOffset = record.offset();
      }
    }
  }

  private static boolean hexDigest(String value) {
    return value != null && value.matches("[0-9a-f]{64}");
  }

  private static void requirePartition(int partition) {
    if (partition < 0 || partition >= LOCAL_PARTITION_COUNT) {
      throw new IllegalArgumentException(
          "partition must be between 0 and " + (LOCAL_PARTITION_COUNT - 1));
    }
  }

  private static void requireCompletePartitionSet(List<Integer> partitions, String topic) {
    if (partitions.size() != LOCAL_PARTITION_COUNT) {
      throw new IllegalArgumentException(
          topic + " must contain exactly 5 partitions");
    }
    for (int partition = 0; partition < partitions.size(); partition++) {
      if (partitions.get(partition) != partition) {
        throw new IllegalArgumentException(
            topic + " partitions must be ordered from 0 through " + (partitions.size() - 1));
      }
    }
  }

  private static String requireText(String value, String field) {
    if (value == null || value.isBlank()) {
      throw new IllegalArgumentException(field + " is required");
    }
    return value;
  }

}
