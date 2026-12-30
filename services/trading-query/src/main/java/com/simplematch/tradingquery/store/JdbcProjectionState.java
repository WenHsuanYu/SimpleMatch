package com.simplematch.tradingquery.store;

import com.simplematch.config.delivery.KafkaMatchingReadCursor.ReadPosition;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.springframework.jdbc.core.JdbcOperations;

/** Owns inbox, contiguous checkpoint, and replay state for JDBC query projections. */
final class JdbcProjectionState {
  private static final String READY = "READY";
  private final JdbcOperations jdbcTemplate;

  JdbcProjectionState(JdbcOperations jdbcTemplate) {
    this.jdbcTemplate = jdbcTemplate;
  }

  boolean claimInbox(String eventId, byte[] payloadSha256, ProjectionSource source) {
    final int inserted = jdbcTemplate.update(
        "INSERT INTO query_service.projection_inbox "
            + "(event_id, source_topic, payload_sha256, partition_id, offset_value, "
            + "received_at_unix_ms) VALUES (?, ?, ?, ?, ?, ?) "
            + "ON CONFLICT DO NOTHING",
        eventId,
        source.topic(),
        payloadSha256,
        source.partition(),
        source.offset(),
        source.observedAtUnixMs());
    if (inserted == 1) {
      return true;
    }
    final Inbox.Entry existing = Inbox.find(jdbcTemplate, eventId)
        .orElseThrow(() -> new IllegalStateException(
            "Query projection inbox has no record after a conflicting INSERT"));
    existing.requireCompatible(eventId, payloadSha256, source);
    return false;
  }

  void consumeAccountDuplicate(ProjectionSource source) {
    final Checkpoint checkpoint = findCheckpoint(source.topic(), source.partition())
        .orElseThrow(() -> gap(source));
    if (!READY.equals(checkpoint.state()) || checkpoint.topicId() != null) {
      throw gap(source);
    }
    if (source.offset() <= checkpoint.offset()) {
      return;
    }
    requireNextReadyPosition(source, checkpoint);
    advance(source);
  }

  void assertContiguous(ProjectionSource source) {
    final Optional<Checkpoint> checkpoint = findCheckpoint(source.topic(), source.partition());
    if (checkpoint.isPresent()) {
      requireNextReadyPosition(source, checkpoint.get());
    }
  }

  private boolean exactRetry(ProjectionSource source, String topicId, String eventId) {
    return Boolean.TRUE.equals(jdbcTemplate.query(
        """
        SELECT 1 FROM query_service.projection_checkpoint
        WHERE source_topic = ? AND partition_id = ? AND recovery_state = 'READY'
          AND source_topic_id = ?
          AND last_processed_offset = ? AND last_event_id = ? FOR UPDATE
        """, rows -> {
          return rows.next();
        }, source.topic(), source.partition(), topicId, source.offset(), eventId));
  }

  /** Advances the pinned predecessor, or accepts only the exact committed event retry. */
  void advanceVerified(
      ProjectionSource source, ReadPosition readPosition, String eventId, boolean duplicate) {
    final int changed = jdbcTemplate.update(
        """
        UPDATE query_service.projection_checkpoint
        SET last_processed_offset = ?, updated_at_unix_ms = ?, last_event_id = ?
        WHERE source_topic = ? AND partition_id = ? AND recovery_state = 'READY'
          AND source_topic_id = ? AND last_processed_offset = ?
        """, source.offset(), source.observedAtUnixMs(), eventId, source.topic(),
        source.partition(), readPosition.topicId(), readPosition.expectedNextOffset() - 1L);
    if (changed != 1 && !(duplicate && exactRetry(source, readPosition.topicId(), eventId))) {
      throw gap(source);
    }
  }

  /** Pins the full topology to the same retained Matching topic in the caller's transaction. */
  Map<Integer, Long> pinAndLoadMatchingPartitions(
      String topicId, Set<Integer> partitions, int count) {
    if (topicId == null || topicId.isBlank() || partitions.isEmpty()) {
      throw new IllegalStateException("Missing Query Matching source identity");
    }
    if (partitions.stream().anyMatch(partition -> partition < 0 || partition >= count)) {
      throw new IllegalArgumentException("Unexpected Query Matching partition");
    }
    final int inserted = jdbcTemplate.update(
        """
        INSERT INTO query_service.projection_checkpoint
          (source_topic, partition_id, last_processed_offset,
           recovery_state, updated_at_unix_ms, source_topic_id)
        SELECT 'matching.events', partition_id, -1, 'READY', 0, ?
        FROM generate_series(0, ? - 1) AS partition_id
        WHERE NOT EXISTS (
          SELECT 1 FROM query_service.projection_checkpoint
          WHERE source_topic = 'matching.events'
        )
        ORDER BY partition_id
        ON CONFLICT (source_topic, partition_id) DO NOTHING
        """, topicId, count);
    final List<MatchingPin> pins = jdbcTemplate.query(
        """
        SELECT partition_id, last_processed_offset, recovery_state, source_topic_id
        FROM query_service.projection_checkpoint
        WHERE source_topic = 'matching.events' AND partition_id >= 0 AND partition_id < ?
        ORDER BY partition_id
        FOR UPDATE
        """, (rows, ignored) -> new MatchingPin(
            rows.getInt(1), rows.getLong(2), rows.getString(3), rows.getString(4)), count);
    if (pins.size() != count) {
      throw new IllegalStateException("Query Matching source pin or recovery state changed");
    }
    for (int partition = 0; partition < count; partition++) {
      final MatchingPin pin = pins.get(partition);
      if (pin.partitionId() != partition || !topicId.equals(pin.topicId())
          || !READY.equals(pin.state())) {
        throw new IllegalStateException("Query Matching source pin or recovery state changed");
      }
    }
    final List<Integer> pinned = jdbcTemplate.queryForList(
        "SELECT partition_id FROM query_service.projection_checkpoint "
            + "WHERE source_topic = 'matching.events'", Integer.class);
    if ((inserted != 0 && inserted != count)
        || pinned.size() != count
        || pinned.stream().anyMatch(id -> id < 0 || id >= count)) {
      throw new IllegalStateException("Query Matching pinned topology changed");
    }
    final Map<Integer, Long> next = new HashMap<>();
    for (int partition : partitions) {
      next.put(partition, Math.addExact(pins.get(partition).lastOffset(), 1L));
    }
    return Map.copyOf(next);
  }

  private record MatchingPin(int partitionId, long lastOffset, String state, String topicId) {}

  void advance(ProjectionSource source) {
    final int changed = jdbcTemplate.update(
        "INSERT INTO query_service.projection_checkpoint "
            + "(source_topic, partition_id, last_processed_offset, recovery_state, "
            + "updated_at_unix_ms) VALUES (?, ?, ?, 'READY', ?) "
            + "ON CONFLICT (source_topic, partition_id) DO UPDATE SET "
            + "last_processed_offset = EXCLUDED.last_processed_offset, "
            + "recovery_state = EXCLUDED.recovery_state, "
            + "updated_at_unix_ms = EXCLUDED.updated_at_unix_ms "
            + "WHERE projection_checkpoint.source_topic_id IS NULL",
        source.topic(), source.partition(), source.offset(), source.observedAtUnixMs());
    if (changed != 1) {
      throw gap(source);
    }
  }

  void markAccountRecoveryRequired(ProjectionSource source) {
    final int changed = jdbcTemplate.update(
        """
        INSERT INTO query_service.projection_checkpoint
          (source_topic, partition_id, last_processed_offset, recovery_state, updated_at_unix_ms)
        VALUES (?, ?, -1, 'GAP_DETECTED', ?)
        ON CONFLICT (source_topic, partition_id) DO UPDATE SET
          recovery_state = 'GAP_DETECTED', updated_at_unix_ms = EXCLUDED.updated_at_unix_ms
        WHERE projection_checkpoint.source_topic_id IS NULL
        """, source.topic(), source.partition(), source.observedAtUnixMs());
    if (changed != 1) {
      throw gap(source);
    }
  }

  private Optional<Checkpoint> findCheckpoint(String sourceTopic, int partition) {
    final List<Checkpoint> checkpoints =
        jdbcTemplate.query(
            "SELECT last_processed_offset, recovery_state, source_topic_id "
                + "FROM query_service.projection_checkpoint "
                + "WHERE source_topic = ? AND partition_id = ?",
            (resultSet, ignored) -> new Checkpoint(
                resultSet.getLong(1), resultSet.getString(2), resultSet.getString(3)),
            sourceTopic,
            partition);
    return checkpoints.stream().findFirst();
  }

  private static void requireNextReadyPosition(ProjectionSource source, Checkpoint checkpoint) {
    if (!READY.equals(checkpoint.state()) || checkpoint.topicId() != null
        || source.offset() != checkpoint.offset() + 1L) {
      throw gap(source);
    }
  }

  private static ProjectionGapException gap(ProjectionSource source) {
    return new ProjectionGapException(
        "Query projection requires replay. Kafka topic="
            + source.topic()
            + " partition="
            + source.partition()
            + " offset="
            + source.offset());
  }

  private static final class Inbox {
    private Inbox() {}

    private static Optional<Entry> find(JdbcOperations jdbcTemplate, String eventId) {
      return jdbcTemplate
          .query(
              "SELECT payload_sha256, source_topic, partition_id, offset_value "
                  + "FROM query_service.projection_inbox WHERE event_id = ?",
              (resultSet, ignored) ->
                  new Entry(
                      resultSet.getBytes(1),
                      resultSet.getString(2),
                      resultSet.getInt(3),
                      resultSet.getLong(4)),
              eventId)
          .stream()
          .findFirst();
    }

    private static final class Entry {
      private final byte[] payloadSha256;
      private final String sourceTopic;
      private final int partition;
      private final long offset;

      private Entry(byte[] payloadSha256, String sourceTopic, int partition, long offset) {
        this.payloadSha256 = payloadSha256.clone();
        this.sourceTopic = sourceTopic;
        this.partition = partition;
        this.offset = offset;
      }

      private void requireCompatible(
          String eventId, byte[] observedPayloadSha256, ProjectionSource observedSource) {
        if (!Arrays.equals(payloadSha256, observedPayloadSha256)) {
          throw new IllegalStateException(
              "Query projection received different payload bytes for EventID " + eventId);
        }
        if (!sourceTopic.equals(observedSource.topic())) {
          throw new IllegalStateException(
              "Query projection received a duplicate EventID from a different Kafka topic: "
                  + eventId);
        }
        if (partition != observedSource.partition()) {
          throw new IllegalStateException(
              "Query projection received a duplicate EventID from a different Kafka partition: "
                  + eventId);
        }
        if (observedSource.offset() < offset) {
          throw new IllegalStateException(
              "Query projection received a duplicate EventID at an earlier Kafka offset: "
                  + eventId);
        }
      }
    }
  }

  private record Checkpoint(long offset, String state, String topicId) {}
}
