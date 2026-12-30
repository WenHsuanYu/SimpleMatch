package com.simplematch.accountservice.store;

import com.simplematch.accountservice.config.MatchingEventConsumerProperties;
import com.simplematch.accountservice.config.AccountMatchingTopologyProperties;
import com.simplematch.config.delivery.KafkaMatchingReadCursor.ReadPosition;
import com.simplematch.contracts.matching.runtime.v1.DeterministicEventConflictException;
import com.simplematch.marketreference.MatchingTopologyProfile;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.support.TransactionTemplate;

/** Owns Account's exact-byte final-event inbox and per-partition progress persistence. */
@Repository
public class JdbcMatchingEventInbox {
  private static final String CONSUMER_NAME =
      MatchingEventConsumerProperties.DEFAULT_CONSUMER_GROUP;
  private static final int SHA256_BYTES = 32;
  private final JdbcTemplate jdbcTemplate;
  private final TransactionTemplate transactions;
  private final int partitionCount;

  /** Creates the Spring-wired final-event inbox adapter using bound topology properties. */
  @Autowired
  public JdbcMatchingEventInbox(
      JdbcTemplate jdbcTemplate,
      TransactionTemplate transactions,
      AccountMatchingTopologyProperties topologyProperties) {
    this(jdbcTemplate, transactions, topologyProperties.topologyProfile());
  }

  /**
   * Creates the transaction-participating Account final-event inbox adapter.
   *
   * <p>Uses the application's transaction infrastructure for source pinning and progress.
   */
  public JdbcMatchingEventInbox(
      JdbcTemplate jdbcTemplate, TransactionTemplate transactions,
      MatchingTopologyProfile topologyProfile) {
    this.jdbcTemplate = jdbcTemplate;
    this.transactions = transactions;
    partitionCount = topologyProfile.partitionCount();
  }

  /** Claims one exact final event or fails closed when the identity's bytes conflict. */
  public boolean claim(byte[] eventId, byte[] payloadSha256, long receivedAtUnixMs) {
    final byte[] identity = requireFixedBytes(eventId, 20, "eventId");
    final byte[] observedHash = requireFixedBytes(payloadSha256, SHA256_BYTES, "payloadSha256");
    final int inserted =
        jdbcTemplate.update(
            """
            INSERT INTO account_service.matching_event_inbox (
              consumer_name, event_id, payload_sha256, received_at_unix_ms
            ) VALUES (?, ?, ?, ?)
            ON CONFLICT (consumer_name, event_id) DO NOTHING
            """,
            CONSUMER_NAME,
            identity,
            observedHash,
            receivedAtUnixMs);
    if (inserted == 1) {
      return true;
    }
    final byte[] existingHash =
        jdbcTemplate.queryForObject(
            """
            SELECT payload_sha256
            FROM account_service.matching_event_inbox
            WHERE consumer_name = ? AND event_id = ?
            """,
            byte[].class,
            CONSUMER_NAME,
            identity);
    assertMatchingHash(identity, existingHash, observedHash);
    return false;
  }

  /** Advances a pinned checkpoint using an ordered read proof, or accepts its exact retry. */
  public void recordVerifiedProgress(
      ReadPosition position, byte[] eventId, long now, boolean duplicate) {
    Objects.requireNonNull(position, "verified Kafka position");
    final byte[] identity = requireFixedBytes(eventId, 20, "eventId");
    final int changed = jdbcTemplate.update(
        """
        UPDATE account_service.matching_event_consumer_progress
        SET last_processed_offset = ?, last_event_id = ?, updated_at_unix_ms = ?
        WHERE consumer_name = ? AND partition_id = ? AND source_topic_id = ?
          AND last_processed_offset = ?
        """, position.offset(), identity, now, CONSUMER_NAME, position.partition(),
        position.topicId(), position.expectedNextOffset() - 1);
    if (changed == 1) {
      return;
    }
    final boolean exactRetry = duplicate && Boolean.TRUE.equals(jdbcTemplate.query(
        """
        SELECT 1 FROM account_service.matching_event_consumer_progress
        WHERE consumer_name = ? AND partition_id = ? AND source_topic_id = ?
          AND last_processed_offset = ? AND last_event_id = ? FOR UPDATE
        """, resultSet -> {
          return resultSet.next();
        }, CONSUMER_NAME, position.partition(),
        position.topicId(), position.offset(), identity));
    if (!exactRetry) {
      throw new IllegalStateException("Account verified Kafka checkpoint changed");
    }
  }

  /** Returns the durable last-processed record offset for every observed Matching partition. */
  public Map<Integer, Long> loadLastProcessedOffsets() {
    return jdbcTemplate.query(
        """
        SELECT partition_id, last_processed_offset
        FROM account_service.matching_event_consumer_progress
        WHERE consumer_name = ? AND last_processed_offset >= 0
        """,
        resultSet -> {
          final Map<Integer, Long> offsets = new HashMap<>();
          while (resultSet.next()) {
            offsets.put(
                resultSet.getInt("partition_id"),
                resultSet.getLong("last_processed_offset"));
          }
          return Map.copyOf(offsets);
        },
        CONSUMER_NAME);
  }

  /** Binds durable partitions to one Kafka topic instance and returns exact next offsets. */
  public Map<Integer, Long> pinAndLoadPartitions(String topicId, Set<Integer> partitions) {
    final var assigned = Set.copyOf(partitions);
    if (topicId == null || topicId.isBlank() || assigned.isEmpty()) {
      throw new IllegalArgumentException("Missing Account Kafka source identity");
    }
    if (assigned.stream().anyMatch(partition -> partition < 0
        || partition >= partitionCount)) {
      throw new IllegalArgumentException("Unexpected Account Kafka partition");
    }
    return Objects.requireNonNull(transactions.execute(
        ignored -> pinPartitions(topicId, assigned)));
  }

  private Map<Integer, Long> pinPartitions(String topicId, Set<Integer> partitions) {
    final Map<Integer, Long> next = new HashMap<>();
    int inserted = 0;
    // Pin the whole topology so disjoint assignments cannot adopt different topic instances.
    for (int partition = 0; partition < partitionCount; partition++) {
      inserted += jdbcTemplate.update(
          """
          INSERT INTO account_service.matching_event_consumer_progress
            (consumer_name, partition_id, last_processed_offset, updated_at_unix_ms,
             source_topic_id)
          VALUES (?, ?, -1, 0, ?)
          ON CONFLICT (consumer_name, partition_id) DO NOTHING
          """, CONSUMER_NAME, partition, topicId);
      final Long offset = jdbcTemplate.query(
          """
          SELECT last_processed_offset
          FROM account_service.matching_event_consumer_progress
          WHERE consumer_name = ? AND partition_id = ? AND source_topic_id = ? FOR UPDATE
          """, rows -> rows.next() ? rows.getLong(1) : null,
          CONSUMER_NAME, partition, topicId);
      if (offset == null) {
        throw new IllegalStateException("Account Kafka source topic instance changed or unpinned");
      }
      if (partitions.contains(partition)) {
        next.put(partition, Math.addExact(offset, 1L));
      }
    }
    // Existing pins must cover exactly the selected topology; never expand or shrink them.
    if ((inserted != 0 && inserted != partitionCount)
        || !Integer.valueOf(partitionCount).equals(jdbcTemplate.queryForObject(
            """
            SELECT COUNT(*) FROM account_service.matching_event_consumer_progress
            WHERE consumer_name = ?
            """, Integer.class, CONSUMER_NAME))) {
      throw new IllegalStateException("Account Kafka source topology changed or incomplete");
    }
    return Map.copyOf(next);
  }

  private byte[] requireFixedBytes(byte[] value, int expectedLength, String name) {
    if (value == null || value.length != expectedLength) {
      throw new IllegalArgumentException(
          name + " must contain exactly " + expectedLength + " bytes");
    }
    return value.clone();
  }

  private void assertMatchingHash(byte[] eventId, byte[] existing, byte[] observed) {
    if (!Arrays.equals(existing, observed)) {
      throw new DeterministicEventConflictException(HexFormat.of().formatHex(eventId));
    }
  }
}
