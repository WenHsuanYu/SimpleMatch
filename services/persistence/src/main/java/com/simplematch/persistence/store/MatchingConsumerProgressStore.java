package com.simplematch.persistence.store;

import com.simplematch.config.delivery.KafkaMatchingReadCursor.ReadPosition;
import com.simplematch.marketreference.MatchingTopologyProfile;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/** Stores Persistence's completed final-event input position for each Kafka partition. */
final class MatchingConsumerProgressStore {
  private static final String CONSUMER_NAME = "persistence-matching-events";
  private final JdbcTemplate jdbcTemplate;
  private final TransactionTemplate transactions;

  MatchingConsumerProgressStore(JdbcTemplate jdbcTemplate) {
    this.jdbcTemplate = jdbcTemplate;
    transactions = new TransactionTemplate(new DataSourceTransactionManager(
        Objects.requireNonNull(jdbcTemplate.getDataSource())));
  }

  void completeRaw(MatchingEventKafkaPosition position, boolean duplicate) {
    final int completed;
    if (position.offset() == 0) {
      completed = jdbcTemplate.update(
          """
          INSERT INTO persistence.matching_consumer_progress (
            consumer_name, partition_id, last_processed_offset, updated_at_unix_ms
          ) VALUES (?, ?, ?, ?)
          ON CONFLICT (consumer_name, partition_id) DO NOTHING
          """, CONSUMER_NAME, position.partition(), position.offset(),
          position.receivedAtUnixMs());
    } else {
      completed = jdbcTemplate.update(
          """
          UPDATE persistence.matching_consumer_progress
          SET last_processed_offset = ?, updated_at_unix_ms = ?
          WHERE consumer_name = ? AND partition_id = ? AND last_processed_offset = ?
            AND source_topic_id IS NULL
          """, position.offset(), position.receivedAtUnixMs(),
          CONSUMER_NAME, position.partition(), position.offset() - 1);
    }
    if (completed == 0 && duplicate) {
      final Long last = jdbcTemplate.query(
          """
          SELECT last_processed_offset FROM persistence.matching_consumer_progress
          WHERE consumer_name = ? AND partition_id = ? AND source_topic_id IS NULL FOR UPDATE
          """, rows -> rows.next() ? rows.getLong(1) : null,
          CONSUMER_NAME, position.partition());
      if (last != null && last >= position.offset()) {
        return;
      }
    }
    if (completed != 1) {
      throw new IllegalStateException(
          "Persistence received noncontiguous Kafka offset at partition "
              + position.partition() + " offset " + position.offset());
    }
  }

  void completeVerified(ReadPosition position, byte[] eventId, long now, boolean duplicate) {
    final int completed = jdbcTemplate.update(
        """
        UPDATE persistence.matching_consumer_progress
        SET last_processed_offset = ?, last_event_id = ?, updated_at_unix_ms = ?
        WHERE consumer_name = ? AND partition_id = ? AND source_topic_id = ?
          AND last_processed_offset = ?
        """, position.offset(), eventId, now, CONSUMER_NAME, position.partition(),
        position.topicId(), position.priorNext() - 1);
    if (completed == 1) {
      return;
    }
    final boolean exactRetry = duplicate && Boolean.TRUE.equals(jdbcTemplate.query(
        """
        SELECT 1 FROM persistence.matching_consumer_progress
        WHERE consumer_name = ? AND partition_id = ? AND source_topic_id = ?
          AND last_processed_offset = ? AND last_event_id = ? FOR UPDATE
        """, rows -> {
          return rows.next();
        }, CONSUMER_NAME, position.partition(), position.topicId(), position.offset(), eventId));
    if (!exactRetry) {
      throw new IllegalStateException("Persistence verified Kafka checkpoint changed");
    }
  }

  Map<Integer, Long> pinAndLoad(String topicId, Set<Integer> partitions) {
    final var assigned = Set.copyOf(partitions);
    if (topicId == null || topicId.isBlank() || assigned.isEmpty()) {
      throw new IllegalStateException("Missing Persistence Kafka source identity");
    }
    if (assigned.stream().anyMatch(partition -> partition < 0
        || partition >= MatchingTopologyProfile.LOCAL_5_400.partitionCount())) {
      throw new IllegalStateException("Unexpected Persistence Kafka partition");
    }
    return Objects.requireNonNull(transactions.execute(
        ignored -> pinPartitions(topicId, assigned)));
  }

  private Map<Integer, Long> pinPartitions(String topicId, Set<Integer> partitions) {
    final Map<Integer, Long> next = new HashMap<>();
    // Pin the whole topology so disjoint assignments cannot adopt different topic instances.
    for (int partition = 0;
        partition < MatchingTopologyProfile.LOCAL_5_400.partitionCount(); partition++) {
      jdbcTemplate.update(
          """
          INSERT INTO persistence.matching_consumer_progress
            (consumer_name, partition_id, last_processed_offset, updated_at_unix_ms,
             source_topic_id)
          VALUES (?, ?, -1, 0, ?)
          ON CONFLICT (consumer_name, partition_id) DO NOTHING
          """, CONSUMER_NAME, partition, topicId);
      final Long previous = jdbcTemplate.query(
          """
          SELECT last_processed_offset FROM persistence.matching_consumer_progress
          WHERE consumer_name = ? AND partition_id = ? AND source_topic_id = ? FOR UPDATE
          """, rows -> rows.next() ? rows.getLong(1) : null,
          CONSUMER_NAME, partition, topicId);
      if (previous == null) {
        throw new IllegalStateException("Persistence Kafka topic instance changed or unpinned");
      }
      if (partitions.contains(partition)) {
        next.put(partition, Math.addExact(previous, 1L));
      }
    }
    return Map.copyOf(next);
  }

  Map<Integer, Long> loadLastProcessedOffsets() {
    return jdbcTemplate.query(
        """
        SELECT partition_id, last_processed_offset
        FROM persistence.matching_consumer_progress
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
}
