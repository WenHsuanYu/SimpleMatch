package com.simplematch.queryservice.store;

import com.simplematch.config.delivery.KafkaMatchingReadCursor.ReadPosition;
import com.simplematch.marketreference.MatchingTopologyProfile;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.springframework.jdbc.core.JdbcOperations;

/** Owns inbox, contiguous checkpoint, and replay state for JDBC query projections. */
final class JdbcQueryProjectionState {
  private static final String READY = "READY";

  private JdbcQueryProjectionState() {}

  static boolean claimInbox(
      JdbcOperations jdbcTemplate,
      String eventId,
      String sourceTopic,
      byte[] payloadSha256,
      QueryProjectionPosition position) {
    final int inserted = jdbcTemplate.update(
        "INSERT INTO query_service.projection_inbox "
            + "(event_id, source_topic, payload_sha256, partition_id, offset_value, "
            + "received_at_unix_ms) VALUES (?, ?, ?, ?, ?, ?) "
            + "ON CONFLICT DO NOTHING",
        eventId,
        sourceTopic,
        payloadSha256,
        position.partition(),
        position.offset(),
        position.observedAtUnixMs());
    if (inserted == 1) {
      return true;
    }
    final Inbox.Entry existing = Inbox.find(jdbcTemplate, eventId)
        .orElseThrow(() -> new IllegalStateException(
            "Query projection inbox has no record after a conflicting INSERT"));
    existing.requireCompatible(eventId, sourceTopic, payloadSha256, position);
    return false;
  }

  static void consumeAccountDuplicate(
      JdbcOperations jdbcTemplate, String sourceTopic, QueryProjectionPosition position) {
    final Checkpoint checkpoint = findCheckpoint(jdbcTemplate, sourceTopic, position.partition())
        .orElseThrow(() -> gap(sourceTopic, position));
    if (!READY.equals(checkpoint.state()) || checkpoint.topicId() != null) {
      throw gap(sourceTopic, position);
    }
    if (position.offset() <= checkpoint.offset()) {
      return;
    }
    requireNextReadyPosition(sourceTopic, position, checkpoint);
    advance(jdbcTemplate, sourceTopic, position);
  }

  static void assertContiguous(
      JdbcOperations jdbcTemplate, String sourceTopic, QueryProjectionPosition position) {
    final Optional<Checkpoint> checkpoint =
        findCheckpoint(jdbcTemplate, sourceTopic, position.partition());
    if (checkpoint.isPresent()) {
      requireNextReadyPosition(sourceTopic, position, checkpoint.get());
    }
  }

  static void guardRawMatching(
      JdbcOperations jdbcTemplate, String sourceTopic, QueryProjectionPosition position) {
    final var checkpoint = findCheckpoint(jdbcTemplate, sourceTopic, position.partition());
    if (checkpoint.isEmpty()) {
      if (position.offset() != 0) {
        throw gap(sourceTopic, position);
      }
      return;
    }
    // Equivalent retries may arrive at the current offset; exact progress CAS checks identity.
    if (checkpoint.get().topicId() != null || !READY.equals(checkpoint.get().state())
        || position.offset() > checkpoint.get().offset() + 1L) {
      throw gap(sourceTopic, position);
    }
  }

  static void advanceRawMatching(
      JdbcOperations jdbcTemplate, String sourceTopic, QueryProjectionPosition position,
      String eventId, boolean duplicate) {
    final int changed = jdbcTemplate.update(
        """
        INSERT INTO query_service.projection_checkpoint (
          source_topic, partition_id, last_processed_offset, recovery_state,
          updated_at_unix_ms, last_event_id)
        SELECT ?, ?, ?, 'READY', ?, ?
        WHERE (? = 0 AND NOT ?) OR EXISTS (
          SELECT 1 FROM query_service.projection_checkpoint
          WHERE source_topic = ? AND partition_id = ?)
        ON CONFLICT (source_topic, partition_id) DO UPDATE SET
          last_processed_offset = EXCLUDED.last_processed_offset,
          updated_at_unix_ms = EXCLUDED.updated_at_unix_ms,
          last_event_id = EXCLUDED.last_event_id
        WHERE projection_checkpoint.source_topic_id IS NULL
          AND projection_checkpoint.recovery_state = 'READY'
          AND projection_checkpoint.last_processed_offset = EXCLUDED.last_processed_offset - 1
        """, sourceTopic, position.partition(), position.offset(), position.observedAtUnixMs(),
        eventId, position.offset(), duplicate, sourceTopic, position.partition());
    if (changed != 1 && !(duplicate && exactRetry(
        jdbcTemplate, sourceTopic, null, position, eventId))) {
      throw gap(sourceTopic, position);
    }
  }

  private static boolean exactRetry(
      JdbcOperations jdbcTemplate, String sourceTopic, String topicId,
      QueryProjectionPosition position, String eventId) {
    return Boolean.TRUE.equals(jdbcTemplate.query(
        """
        SELECT 1 FROM query_service.projection_checkpoint
        WHERE source_topic = ? AND partition_id = ? AND recovery_state = 'READY'
          AND source_topic_id IS NOT DISTINCT FROM ?
          AND last_processed_offset = ? AND last_event_id = ? FOR UPDATE
        """, rows -> {
          return rows.next();
        }, sourceTopic, position.partition(), topicId, position.offset(), eventId));
  }

  /** Advances the pinned predecessor, or accepts only the exact committed event retry. */
  static void advanceVerified(JdbcOperations jdbcTemplate, String sourceTopic,
      QueryProjectionPosition position, ReadPosition readPosition,
      String eventId, boolean duplicate) {
    final int changed = jdbcTemplate.update(
        """
        UPDATE query_service.projection_checkpoint
        SET last_processed_offset = ?, updated_at_unix_ms = ?, last_event_id = ?
        WHERE source_topic = ? AND partition_id = ? AND recovery_state = 'READY'
          AND source_topic_id = ? AND last_processed_offset = ?
        """, position.offset(), position.observedAtUnixMs(), eventId, sourceTopic,
        position.partition(), readPosition.topicId(), readPosition.priorNext() - 1L);
    if (changed != 1 && !(duplicate && exactRetry(
        jdbcTemplate, sourceTopic, readPosition.topicId(), position, eventId))) {
      throw gap(sourceTopic, position);
    }
  }

  static void markVerifiedRecoveryRequired(JdbcOperations jdbcTemplate, String sourceTopic,
      QueryProjectionPosition position, ReadPosition readPosition) {
    // Failed or superseded assignments must never poison a different durable predecessor.
    jdbcTemplate.update(
        """
        UPDATE query_service.projection_checkpoint
        SET recovery_state = 'GAP_DETECTED', updated_at_unix_ms = ?
        WHERE source_topic = ? AND partition_id = ? AND recovery_state = 'READY'
          AND source_topic_id = ? AND last_processed_offset = ?
        """, position.observedAtUnixMs(), sourceTopic, position.partition(),
        readPosition.topicId(), readPosition.priorNext() - 1L);
  }

  /** Pins the full topology to the same retained Matching topic in the caller's transaction. */
  static Map<Integer, Long> pinMatching(JdbcOperations jdbcTemplate,
      String topicId, Set<Integer> partitions) {
    if (topicId == null || topicId.isBlank() || partitions.isEmpty()) {
      throw new IllegalStateException("Missing Query Matching source identity");
    }
    final int count = MatchingTopologyProfile.LOCAL_5_400.partitionCount();
    if (partitions.stream().anyMatch(partition -> partition < 0 || partition >= count)) {
      throw new IllegalArgumentException("Unexpected Query Matching partition");
    }
    final Map<Integer, Long> next = new HashMap<>();
    for (int partition = 0; partition < count; partition++) {
      jdbcTemplate.update(
          """
          INSERT INTO query_service.projection_checkpoint
            (source_topic, partition_id, last_processed_offset,
             recovery_state, updated_at_unix_ms, source_topic_id)
          VALUES ('matching.events', ?, -1, 'READY', 0, ?)
          ON CONFLICT (source_topic, partition_id) DO NOTHING
          """, partition, topicId);
      final List<MatchingPin> pins = jdbcTemplate.query(
          """
          SELECT last_processed_offset, recovery_state, source_topic_id
          FROM query_service.projection_checkpoint
          WHERE source_topic = 'matching.events' AND partition_id = ? FOR UPDATE
          """, (rows, ignored) -> new MatchingPin(
              rows.getLong(1), rows.getString(2), rows.getString(3)), partition);
      if (pins.size() != 1 || !topicId.equals(pins.getFirst().topicId())
          || !READY.equals(pins.getFirst().state())) {
        throw new IllegalStateException("Query Matching source pin or recovery state changed");
      }
      if (partitions.contains(partition)) {
        next.put(partition, Math.addExact(pins.getFirst().lastOffset(), 1L));
      }
    }
    return Map.copyOf(next);
  }

  private record MatchingPin(long lastOffset, String state, String topicId) {}

  static void advance(
      JdbcOperations jdbcTemplate, String sourceTopic, QueryProjectionPosition position) {
    final int changed = jdbcTemplate.update(
        "INSERT INTO query_service.projection_checkpoint "
            + "(source_topic, partition_id, last_processed_offset, recovery_state, "
            + "updated_at_unix_ms) VALUES (?, ?, ?, 'READY', ?) "
            + "ON CONFLICT (source_topic, partition_id) DO UPDATE SET "
            + "last_processed_offset = EXCLUDED.last_processed_offset, "
            + "recovery_state = EXCLUDED.recovery_state, "
            + "updated_at_unix_ms = EXCLUDED.updated_at_unix_ms "
            + "WHERE projection_checkpoint.source_topic_id IS NULL",
        sourceTopic, position.partition(), position.offset(), position.observedAtUnixMs());
    if (changed != 1) {
      throw gap(sourceTopic, position);
    }
  }

  static void markRecoveryRequired(
      JdbcOperations jdbcTemplate, String sourceTopic, QueryProjectionPosition position) {
    final int changed = jdbcTemplate.update(
        """
        INSERT INTO query_service.projection_checkpoint
          (source_topic, partition_id, last_processed_offset, recovery_state, updated_at_unix_ms)
        VALUES (?, ?, ?, 'GAP_DETECTED', ?)
        ON CONFLICT (source_topic, partition_id) DO UPDATE SET
          recovery_state = 'GAP_DETECTED', updated_at_unix_ms = EXCLUDED.updated_at_unix_ms
        WHERE projection_checkpoint.source_topic_id IS NULL
        """, sourceTopic, position.partition(),
        "matching.events".equals(sourceTopic) ? -1L : Math.max(0L, position.offset() - 1L),
        position.observedAtUnixMs());
    if (changed != 1) {
      throw gap(sourceTopic, position);
    }
  }

  static void resetForReplay(JdbcOperations jdbcTemplate) {
    jdbcTemplate.update("DELETE FROM query_service.execution_read_model");
    jdbcTemplate.update("DELETE FROM query_service.order_read_model");
    jdbcTemplate.update("DELETE FROM query_service.account_summary_read_model");
    jdbcTemplate.update("DELETE FROM query_service.projection_inbox");
    jdbcTemplate.update("DELETE FROM query_service.projection_checkpoint "
        + "WHERE source_topic_id IS NULL");
    jdbcTemplate.update("UPDATE query_service.projection_checkpoint SET "
        + "last_processed_offset = -1, last_event_id = NULL, recovery_state = 'READY', "
        + "updated_at_unix_ms = 0 WHERE source_topic_id IS NOT NULL");
    jdbcTemplate.update("DELETE FROM query_service.active_market_reference");
  }

  private static Optional<Checkpoint> findCheckpoint(
      JdbcOperations jdbcTemplate, String sourceTopic, int partition) {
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

  private static void requireNextReadyPosition(
      String sourceTopic, QueryProjectionPosition position, Checkpoint checkpoint) {
    if (!READY.equals(checkpoint.state()) || checkpoint.topicId() != null
        || position.offset() != checkpoint.offset() + 1L) {
      throw gap(sourceTopic, position);
    }
  }

  private static QueryProjectionGapException gap(
      String sourceTopic, QueryProjectionPosition position) {
    return new QueryProjectionGapException(
        "Query projection requires replay. Kafka topic="
            + sourceTopic
            + " partition="
            + position.partition()
            + " offset="
            + position.offset());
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
          String eventId,
          String observedTopic,
          byte[] observedPayloadSha256,
          QueryProjectionPosition observedPosition) {
        if (!Arrays.equals(payloadSha256, observedPayloadSha256)) {
          throw new IllegalStateException(
              "Query projection received different payload bytes for EventID " + eventId);
        }
        if (!sourceTopic.equals(observedTopic)) {
          throw new IllegalStateException(
              "Query projection received a duplicate EventID from a different Kafka topic: "
                  + eventId);
        }
        if (partition != observedPosition.partition()) {
          throw new IllegalStateException(
              "Query projection received a duplicate EventID from a different Kafka partition: "
                  + eventId);
        }
        if (observedPosition.offset() < offset) {
          throw new IllegalStateException(
              "Query projection received a duplicate EventID at an earlier Kafka offset: "
                  + eventId);
        }
      }
    }
  }

  private record Checkpoint(long offset, String state, String topicId) {}
}
