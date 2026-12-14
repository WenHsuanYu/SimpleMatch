package com.simplematch.quickfixgateway.store;

import com.simplematch.config.delivery.KafkaMatchingReadCursor.ReadPosition;
import com.simplematch.marketreference.MatchingTopologyProfile;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import org.springframework.jdbc.core.JdbcTemplate;

/** SQL operations for completed final-event input positions of the Gateway critical consumer. */
final class FinalFixDeliveryProgressStore {
  private static final String CONSUMER_NAME = "quickfix-final-matching-events";

  private FinalFixDeliveryProgressStore() {}

  static void advance(JdbcTemplate jdbcTemplate, FinalFixDeliveryKafkaPosition position) {
    applyProgress(jdbcTemplate, position, false);
  }

  static void advanceDuplicate(JdbcTemplate jdbcTemplate, FinalFixDeliveryKafkaPosition position) {
    applyProgress(jdbcTemplate, position, true);
  }

  static void advanceVerified(
      JdbcTemplate jdbcTemplate, ReadPosition position, byte[] eventId, long now,
      boolean duplicate) {
    final int changed = jdbcTemplate.update(
        """
        UPDATE quickfix_gateway.matching_consumer_progress
        SET last_processed_offset = ?, last_event_id = ?, updated_at_unix_ms = ?
        WHERE consumer_name = ? AND partition_id = ? AND source_topic_id = ?
          AND last_processed_offset = ?
        """, position.offset(), eventId, now, CONSUMER_NAME, position.partition(),
        position.topicId(), position.priorNext() - 1);
    if (changed == 1) {
      return;
    }
    final boolean exactRetry = duplicate && Boolean.TRUE.equals(jdbcTemplate.query(
        """
        SELECT 1 FROM quickfix_gateway.matching_consumer_progress
        WHERE consumer_name = ? AND partition_id = ? AND source_topic_id = ?
          AND last_processed_offset = ? AND last_event_id = ? FOR UPDATE
        """, rows -> {
          return rows.next();
        }, CONSUMER_NAME, position.partition(), position.topicId(), position.offset(), eventId));
    if (!exactRetry) {
      throw new IllegalStateException("Gateway verified Kafka checkpoint changed");
    }
  }

  private static void applyProgress(
      JdbcTemplate jdbcTemplate, FinalFixDeliveryKafkaPosition position,
      boolean allowPriorPosition) {
    final int completed = jdbcTemplate.update(
        """
        INSERT INTO quickfix_gateway.matching_consumer_progress (
          consumer_name, partition_id, last_processed_offset, updated_at_unix_ms
        )
        SELECT ?, ?, ?, ?
        WHERE ? = 0 OR EXISTS (
          SELECT 1 FROM quickfix_gateway.matching_consumer_progress
          WHERE consumer_name = ? AND partition_id = ?
        )
        ON CONFLICT (consumer_name, partition_id) DO UPDATE SET
          last_processed_offset = GREATEST(
            matching_consumer_progress.last_processed_offset, EXCLUDED.last_processed_offset),
          updated_at_unix_ms = CASE
            WHEN matching_consumer_progress.last_processed_offset < EXCLUDED.last_processed_offset
              THEN EXCLUDED.updated_at_unix_ms
            ELSE matching_consumer_progress.updated_at_unix_ms
          END
        WHERE matching_consumer_progress.source_topic_id IS NULL
          AND (matching_consumer_progress.last_processed_offset =
                EXCLUDED.last_processed_offset - 1
          OR (? AND matching_consumer_progress.last_processed_offset >=
                EXCLUDED.last_processed_offset))
        """,
        CONSUMER_NAME,
        position.partition(),
        position.offset(),
        position.observedAtUnixMs(),
        position.offset(),
        CONSUMER_NAME,
        position.partition(),
        allowPriorPosition);
    if (completed != 1) {
      throw new IllegalStateException(
          "Gateway received noncontiguous Kafka offset at partition "
              + position.partition() + " offset " + position.offset());
    }
  }

  static Map<Integer, Long> loadLastProcessedOffsets(JdbcTemplate jdbcTemplate) {
    return jdbcTemplate.query(
        """
        SELECT partition_id, last_processed_offset
        FROM quickfix_gateway.matching_consumer_progress
        WHERE consumer_name = ? AND last_processed_offset >= 0
        ORDER BY partition_id
        """,
        resultSet -> {
          final Map<Integer, Long> offsets = new HashMap<>();
          while (resultSet.next()) {
            offsets.put(
                resultSet.getInt("partition_id"), resultSet.getLong("last_processed_offset"));
          }
          return Map.copyOf(offsets);
        },
        CONSUMER_NAME);
  }

  static Map<Integer, Long> pinPartitions(
      JdbcTemplate jdbcTemplate, String topicId, Set<Integer> partitions) {
    final Map<Integer, Long> next = new HashMap<>();
    // Pin the full topology to keep disjoint assignments on the same topic instance.
    for (int partition = 0;
        partition < MatchingTopologyProfile.LOCAL_5_400.partitionCount(); partition++) {
      jdbcTemplate.update(
          """
          INSERT INTO quickfix_gateway.matching_consumer_progress
            (consumer_name, partition_id, last_processed_offset, updated_at_unix_ms,
             source_topic_id)
          VALUES (?, ?, -1, 0, ?)
          ON CONFLICT (consumer_name, partition_id) DO NOTHING
          """, CONSUMER_NAME, partition, topicId);
      final Long offset = jdbcTemplate.query(
          """
          SELECT last_processed_offset
          FROM quickfix_gateway.matching_consumer_progress
          WHERE consumer_name = ? AND partition_id = ? AND source_topic_id = ? FOR UPDATE
          """, rows -> rows.next() ? rows.getLong(1) : null,
          CONSUMER_NAME, partition, topicId);
      if (offset == null) {
        throw new IllegalStateException("Gateway Kafka source topic instance changed or unpinned");
      }
      if (partitions.contains(partition)) {
        next.put(partition, Math.addExact(offset, 1L));
      }
    }
    return Map.copyOf(next);
  }
}
