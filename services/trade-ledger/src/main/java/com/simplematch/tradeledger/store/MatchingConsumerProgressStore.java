package com.simplematch.tradeledger.store;

import com.simplematch.config.delivery.KafkaMatchingReadCursor.ReadPosition;
import com.simplematch.marketreference.MatchingTopologyProfile;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.IntStream;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/** Stores Trade Ledger's completed final-event input position for each Kafka partition. */
final class MatchingConsumerProgressStore {
  private static final String CONSUMER_NAME = "persistence-matching-events";
  private final JdbcTemplate jdbcTemplate;
  private final JdbcClient jdbcClient;
  private final TransactionTemplate transactions;
  private final int partitionCount;

  MatchingConsumerProgressStore(
      JdbcTemplate jdbcTemplate, PlatformTransactionManager transactionManager,
      MatchingTopologyProfile topologyProfile) {
    this.jdbcTemplate = jdbcTemplate;
    this.jdbcClient = JdbcClient.create(jdbcTemplate);
    transactions = new TransactionTemplate(transactionManager);
    partitionCount = topologyProfile.partitionCount();
  }

  void completeVerified(ReadPosition position, byte[] eventId, long now, boolean duplicate) {
    final int completed = jdbcClient
        .sql(
            """
            UPDATE persistence.matching_consumer_progress
            SET last_processed_offset = :offset, last_event_id = :eventId,
                updated_at_unix_ms = :now
            WHERE consumer_name = :consumerName AND partition_id = :partitionId
              AND source_topic_id = :topicId AND last_processed_offset = :expectedPrev
            """)
        .param("offset", position.offset())
        .param("eventId", eventId)
        .param("now", now)
        .param("consumerName", CONSUMER_NAME)
        .param("partitionId", position.partition())
        .param("topicId", position.topicId())
        .param("expectedPrev", position.expectedNextOffset() - 1)
        .update();
    if (completed == 1) {
      return;
    }
    final boolean exactRetry = duplicate && jdbcClient
        .sql(
            """
            SELECT 1 FROM persistence.matching_consumer_progress
            WHERE consumer_name = :consumerName AND partition_id = :partitionId
              AND source_topic_id = :topicId AND last_processed_offset = :offset
              AND last_event_id = :eventId FOR UPDATE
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
      throw new IllegalStateException("Trade Ledger verified Kafka checkpoint changed");
    }
  }

  Map<Integer, Long> pinAndLoadPartitions(String topicId, Set<Integer> partitions) {
    final var assigned = Set.copyOf(partitions);
    if (topicId == null || topicId.isBlank() || assigned.isEmpty()) {
      throw new IllegalStateException("Missing Trade Ledger Kafka source identity");
    }
    if (assigned.stream().anyMatch(partition -> partition < 0
        || partition >= partitionCount)) {
      throw new IllegalStateException("Unexpected Trade Ledger Kafka partition");
    }
    return Objects.requireNonNull(transactions.execute(
        ignored -> pinPartitions(topicId, assigned)));
  }

  private Map<Integer, Long> pinPartitions(String topicId, Set<Integer> partitions) {
    // Pin the whole topology in one batch so disjoint assignments share the same topic instance.
    final List<Object[]> rows = IntStream.range(0, partitionCount)
        .<Object[]>mapToObj(partition -> new Object[] {CONSUMER_NAME, partition, topicId})
        .toList();
    final int[] counts = jdbcTemplate.batchUpdate(
        """
        INSERT INTO persistence.matching_consumer_progress
          (consumer_name, partition_id, last_processed_offset, updated_at_unix_ms,
           source_topic_id)
        VALUES (?, ?, -1, 0, ?)
        ON CONFLICT (consumer_name, partition_id) DO NOTHING
        """, rows);
    int inserted = 0;
    for (int count : counts) {
      inserted += count;
    }
    final Map<Integer, Long> locked = jdbcClient
        .sql(
            """
            SELECT partition_id, last_processed_offset
            FROM persistence.matching_consumer_progress
            WHERE consumer_name = :consumerName AND source_topic_id = :topicId
              AND partition_id < :partitionCount
            ORDER BY partition_id
            FOR UPDATE
            """)
        .param("consumerName", CONSUMER_NAME)
        .param("topicId", topicId)
        .param("partitionCount", partitionCount)
        .query(
            rs -> {
              final Map<Integer, Long> map = new HashMap<>();
              while (rs.next()) {
                map.put(rs.getInt("partition_id"), rs.getLong("last_processed_offset"));
              }
              return map;
            });
    if (locked.size() != partitionCount) {
      throw new IllegalStateException("Trade Ledger Kafka topic instance changed or unpinned");
    }
    // Existing pins must cover exactly the selected topology; never expand or shrink them.
    final int totalRows = jdbcClient
        .sql(
            """
            SELECT COUNT(*) FROM persistence.matching_consumer_progress
            WHERE consumer_name = :consumerName
            """)
        .param("consumerName", CONSUMER_NAME)
        .query(Integer.class)
        .single();
    if ((inserted != 0 && inserted != partitionCount) || totalRows != partitionCount) {
      throw new IllegalStateException("Trade Ledger Kafka source topology changed or incomplete");
    }
    final Map<Integer, Long> next = new HashMap<>();
    for (int partition : partitions) {
      final Long previous = locked.get(partition);
      if (previous == null) {
        throw new IllegalStateException("Trade Ledger Kafka topic instance changed or unpinned");
      }
      next.put(partition, Math.addExact(previous, 1L));
    }
    return Map.copyOf(next);
  }

  Map<Integer, Long> loadLastProcessedOffsets() {
    return jdbcClient
        .sql(
            """
            SELECT partition_id, last_processed_offset
            FROM persistence.matching_consumer_progress
            WHERE consumer_name = :consumerName AND last_processed_offset >= 0
            ORDER BY partition_id
            """)
        .param("consumerName", CONSUMER_NAME)
        .query(
            resultSet -> {
              final Map<Integer, Long> offsets = new HashMap<>();
              while (resultSet.next()) {
                offsets.put(
                    resultSet.getInt("partition_id"), resultSet.getLong("last_processed_offset"));
              }
              return Map.copyOf(offsets);
            });
  }
}
