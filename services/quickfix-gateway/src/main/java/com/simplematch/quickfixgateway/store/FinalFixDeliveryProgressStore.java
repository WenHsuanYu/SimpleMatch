package com.simplematch.quickfixgateway.store;

import java.util.HashMap;
import java.util.Map;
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
        WHERE matching_consumer_progress.last_processed_offset =
                EXCLUDED.last_processed_offset - 1
          OR (? AND matching_consumer_progress.last_processed_offset >=
                EXCLUDED.last_processed_offset)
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
