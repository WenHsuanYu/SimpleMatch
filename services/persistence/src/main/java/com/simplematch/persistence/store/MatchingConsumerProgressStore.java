package com.simplematch.persistence.store;

import java.util.HashMap;
import java.util.Map;
import org.springframework.jdbc.core.JdbcTemplate;

/** Stores Persistence's completed final-event input position for each Kafka partition. */
final class MatchingConsumerProgressStore {
  private static final String CONSUMER_NAME = "persistence-matching-events";
  private final JdbcTemplate jdbcTemplate;

  MatchingConsumerProgressStore(JdbcTemplate jdbcTemplate) {
    this.jdbcTemplate = jdbcTemplate;
  }

  void completeNewEvent(MatchingEventKafkaPosition position) {
    advance(position, false);
  }

  void completeDuplicate(MatchingEventKafkaPosition position) {
    advance(position, true);
  }

  private void advance(MatchingEventKafkaPosition position, boolean allowPriorPosition) {
    final int completed = jdbcTemplate.update(
        """
        INSERT INTO persistence.matching_consumer_progress (
          consumer_name, partition_id, last_processed_offset, updated_at_unix_ms
        )
        SELECT ?, ?, ?, ?
        WHERE ? = 0 OR EXISTS (
          SELECT 1 FROM persistence.matching_consumer_progress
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
        WHERE matching_consumer_progress.last_processed_offset =
                EXCLUDED.last_processed_offset - 1
          OR (? AND matching_consumer_progress.last_processed_offset >=
                EXCLUDED.last_processed_offset)
        """,
        CONSUMER_NAME,
        position.partition(),
        position.offset(),
        position.receivedAtUnixMs(),
        position.offset(),
        CONSUMER_NAME,
        position.partition(),
        allowPriorPosition);
    if (completed != 1) {
      throw new IllegalStateException(
          "Persistence received noncontiguous Kafka offset at partition "
              + position.partition() + " offset " + position.offset());
    }
  }

  Map<Integer, Long> loadLastProcessedOffsets() {
    return jdbcTemplate.query(
        """
        SELECT partition_id, last_processed_offset
        FROM persistence.matching_consumer_progress
        WHERE consumer_name = ?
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
}
