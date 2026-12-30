package com.simplematch.quickfixgateway.store;

import com.simplematch.config.delivery.KafkaMatchingReadCursor.ReadPosition;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;

/** SQL operations for completed final-event input positions of the Gateway critical consumer. */
final class JdbcDeliveryProgressStore {
  private static final String CONSUMER_NAME = "quickfix-final-matching-events";

  private final JdbcTemplate jdbcTemplate;
  private final JdbcClient jdbcClient;
  private final int partitionCount;

  private record PartitionOffset(int partitionId, long lastProcessedOffset) {}

  JdbcDeliveryProgressStore(
      JdbcTemplate jdbcTemplate, JdbcClient jdbcClient, int partitionCount) {
    this.jdbcTemplate = jdbcTemplate;
    this.jdbcClient = jdbcClient;
    this.partitionCount = partitionCount;
  }

  void advanceVerified(ReadPosition position, byte[] eventId, long now, boolean duplicate) {
    final int changed = jdbcClient.sql(
        """
        UPDATE quickfix_gateway.matching_consumer_progress
        SET last_processed_offset = :offset, last_event_id = :eventId, updated_at_unix_ms = :now
        WHERE consumer_name = :consumerName AND partition_id = :partitionId
          AND source_topic_id = :topicId AND last_processed_offset = :expectedPreviousOffset
        """)
        .param("offset", position.offset())
        .param("eventId", eventId)
        .param("now", now)
        .param("consumerName", CONSUMER_NAME)
        .param("partitionId", position.partition())
        .param("topicId", position.topicId())
        .param("expectedPreviousOffset", position.expectedNextOffset() - 1)
        .update();
    if (changed == 1) {
      return;
    }
    final boolean exactRetry = duplicate && jdbcClient.sql(
        """
        SELECT 1 FROM quickfix_gateway.matching_consumer_progress
        WHERE consumer_name = :consumerName AND partition_id = :partitionId
          AND source_topic_id = :topicId AND last_processed_offset = :offset
          AND last_event_id = :eventId
        FOR UPDATE
        """)
        .param("consumerName", CONSUMER_NAME)
        .param("partitionId", position.partition())
        .param("topicId", position.topicId())
        .param("offset", position.offset())
        .param("eventId", eventId)
        .query(Integer.class)
        .optional()
        .isPresent();
    if (!exactRetry) {
      throw new IllegalStateException("Gateway verified Kafka checkpoint changed");
    }
  }

  Map<Integer, Long> loadCommittedOffsets() {
    return jdbcClient.sql(
        """
        SELECT partition_id, last_processed_offset
        FROM quickfix_gateway.matching_consumer_progress
        WHERE consumer_name = :consumerName AND last_processed_offset >= 0
        ORDER BY partition_id
        """)
        .param("consumerName", CONSUMER_NAME)
        .query(PartitionOffset.class)
        .list()
        .stream()
        .collect(Collectors.toUnmodifiableMap(
            PartitionOffset::partitionId, PartitionOffset::lastProcessedOffset));
  }

  Map<Integer, Long> pinPartitions(String topicId, Set<Integer> partitions) {
    final String insertSql =
        """
        INSERT INTO quickfix_gateway.matching_consumer_progress
          (consumer_name, partition_id, last_processed_offset, updated_at_unix_ms,
           source_topic_id)
        VALUES (?, ?, -1, 0, ?)
        ON CONFLICT (consumer_name, partition_id) DO NOTHING
        """;
    // Pin and lock partition 0 first to serialize concurrent initial pins across the topology.
    final int insertedZero = jdbcTemplate.update(insertSql, CONSUMER_NAME, 0, topicId);
    final Long offsetZero = jdbcClient.sql(
        """
        SELECT last_processed_offset
        FROM quickfix_gateway.matching_consumer_progress
        WHERE consumer_name = :consumerName AND partition_id = 0 AND source_topic_id = :topicId
        FOR UPDATE
        """)
        .param("consumerName", CONSUMER_NAME)
        .param("topicId", topicId)
        .query(Long.class)
        .optional()
        .orElse(null);
    if (offsetZero == null) {
      throw new IllegalStateException("Gateway Kafka source topic instance changed or unpinned");
    }
    requirePinnedTopology(insertedZero == 1);

    final Map<Integer, Long> next = new HashMap<>();
    if (partitions.contains(0)) {
      next.put(0, Math.addExact(offsetZero, 1L));
    }
    if (partitionCount > 1) {
      final List<Object[]> remaining = new ArrayList<>(partitionCount - 1);
      for (int partition = 1; partition < partitionCount; partition++) {
        remaining.add(new Object[] {CONSUMER_NAME, partition, topicId});
      }
      jdbcTemplate.batchUpdate(insertSql, remaining);
      final Map<Integer, Long> locked = jdbcClient.sql(
          """
          SELECT partition_id, last_processed_offset
          FROM quickfix_gateway.matching_consumer_progress
          WHERE consumer_name = :consumerName AND source_topic_id = :topicId
            AND partition_id >= 1 AND partition_id < :partitionCount
          ORDER BY partition_id
          FOR UPDATE
          """)
          .param("consumerName", CONSUMER_NAME)
          .param("topicId", topicId)
          .param("partitionCount", partitionCount)
          .query(PartitionOffset.class)
          .list()
          .stream()
          .collect(Collectors.toMap(
              PartitionOffset::partitionId, PartitionOffset::lastProcessedOffset));
      if (locked.size() != partitionCount - 1) {
        throw new IllegalStateException("Gateway Kafka source topic instance changed or unpinned");
      }
      for (int partition = 1; partition < partitionCount; partition++) {
        if (partitions.contains(partition)) {
          next.put(partition, Math.addExact(locked.get(partition), 1L));
        }
      }
    }
    return Map.copyOf(next);
  }

  private void requirePinnedTopology(boolean firstPin) {
    // Partition zero is locked before this check, serializing concurrent initial pins.
    final List<Integer> pinned = jdbcClient.sql(
        """
        SELECT partition_id FROM quickfix_gateway.matching_consumer_progress
        WHERE consumer_name = :consumerName ORDER BY partition_id
        """)
        .param("consumerName", CONSUMER_NAME)
        .query(Integer.class)
        .list();
    final boolean valid = firstPin ? pinned.equals(List.of(0))
        : pinned.size() == partitionCount && pinned.getLast() == partitionCount - 1;
    if (!valid) {
      throw new IllegalStateException("Gateway Kafka source topology changed or incomplete");
    }
  }
}
