package com.simplematch.accountservice.store;

import com.simplematch.config.delivery.KafkaMatchingReadCursor.ReadPosition;
import com.simplematch.contracts.matching.runtime.v1.DeterministicEventConflictException;
import com.simplematch.marketreference.MatchingTopologyProfile;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.support.TransactionTemplate;

/** Owns Account's exact-byte final-event inbox and per-partition progress persistence. */
@Repository
public class JdbcFinalMatchingEventAccountInbox {
  private static final String CONSUMER_NAME = "account-final-matching-events";
  private final JdbcTemplate jdbcTemplate;
  private final TransactionTemplate transactions;

  /**
   * Creates the transaction-participating Account final-event inbox adapter.
   *
   * <p>The adapter owns its {@link JdbcTemplate} configuration while sharing the caller's
   * transaction-participating data source.
   */
  public JdbcFinalMatchingEventAccountInbox(JdbcTemplate jdbcTemplate) {
    final var dataSource = Objects.requireNonNull(jdbcTemplate.getDataSource());
    this.jdbcTemplate = new JdbcTemplate(dataSource);
    transactions = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
  }

  /** Claims one exact final event or fails closed when the identity's bytes conflict. */
  public boolean claim(byte[] eventId, byte[] payloadSha256, long receivedAtUnixMs) {
    final byte[] identity = requireSha256(eventId, "eventId");
    final byte[] observedHash = requireSha256(payloadSha256, "payloadSha256");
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

  /** Advances local progress only as part of the caller's final-event transaction. */
  public void recordProgress(int kafkaPartition, long kafkaOffset, long observedAtUnixMs) {
    if (kafkaPartition < 0
        || kafkaPartition >= MatchingTopologyProfile.LOCAL_5_400.partitionCount()
        || kafkaOffset < 0
        || observedAtUnixMs < 0) {
      throw new IllegalArgumentException(
          "Kafka partition must be between 0 and 4. "
              + "Kafka offset and observation time must be non-negative.");
    }
    final int updated;
    if (kafkaOffset == 0) {
      updated = jdbcTemplate.update(
          """
          INSERT INTO account_service.matching_event_consumer_progress (
            consumer_name, partition_id, last_processed_offset, updated_at_unix_ms
          ) VALUES (?, ?, ?, ?)
          ON CONFLICT (consumer_name, partition_id) DO NOTHING
          """, CONSUMER_NAME, kafkaPartition, kafkaOffset, observedAtUnixMs);
    } else {
      updated = jdbcTemplate.update(
          """
          UPDATE account_service.matching_event_consumer_progress
          SET last_processed_offset = ?, updated_at_unix_ms = ?
          WHERE consumer_name = ? AND partition_id = ? AND last_processed_offset = ?
            AND source_topic_id IS NULL
          """, kafkaOffset, observedAtUnixMs, CONSUMER_NAME, kafkaPartition,
          kafkaOffset - 1);
    }
    if (updated != 1) {
      throw new IllegalStateException(
          "Account received noncontiguous or stale Kafka read at partition "
              + kafkaPartition + " offset " + kafkaOffset);
    }
  }

  /** Advances a pinned checkpoint using an ordered read proof, or accepts its exact retry. */
  public void recordVerifiedProgress(
      ReadPosition position, byte[] eventId, long now, boolean duplicate) {
    Objects.requireNonNull(position, "verified Kafka position");
    final byte[] identity = requireSha256(eventId, "eventId");
    final int changed = jdbcTemplate.update(
        """
        UPDATE account_service.matching_event_consumer_progress
        SET last_processed_offset = ?, last_event_id = ?, updated_at_unix_ms = ?
        WHERE consumer_name = ? AND partition_id = ? AND source_topic_id = ?
          AND last_processed_offset = ?
        """, position.offset(), identity, now, CONSUMER_NAME, position.partition(),
        position.topicId(), position.priorNext() - 1);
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

  /** Retains raw direct-seam duplicate offsets without admitting an arbitrary forward gap. */
  public void recordRawDuplicateProgress(int partition, long offset, long now) {
    if (partition < 0 || partition >= MatchingTopologyProfile.LOCAL_5_400.partitionCount()
        || offset < 0 || now < 0) {
      throw new IllegalArgumentException("Invalid Account duplicate Kafka position");
    }
    final int changed = jdbcTemplate.update(
        """
        UPDATE account_service.matching_event_consumer_progress
        SET last_processed_offset = ?, updated_at_unix_ms = ?
        WHERE consumer_name = ? AND partition_id = ?
          AND last_processed_offset = ?
          AND source_topic_id IS NULL
        """, offset, now, CONSUMER_NAME, partition, offset - 1);
    if (changed == 1) {
      return;
    }
    final Long last = jdbcTemplate.query(
        """
        SELECT last_processed_offset FROM account_service.matching_event_consumer_progress
        WHERE consumer_name = ? AND partition_id = ? AND source_topic_id IS NULL FOR UPDATE
        """, resultSet -> resultSet.next() ? resultSet.getLong(1) : null,
        CONSUMER_NAME, partition);
    if (last == null || last < offset) {
      throw new IllegalStateException("Account duplicate lacks a durable predecessor");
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
  public Map<Integer, Long> pinAndLoad(String topicId, Set<Integer> partitions) {
    final var assigned = Set.copyOf(partitions);
    if (topicId == null || topicId.isBlank() || assigned.isEmpty()) {
      throw new IllegalArgumentException("Missing Account Kafka source identity");
    }
    if (assigned.stream().anyMatch(partition -> partition < 0
        || partition >= MatchingTopologyProfile.LOCAL_5_400.partitionCount())) {
      throw new IllegalArgumentException("Unexpected Account Kafka partition");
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
    return Map.copyOf(next);
  }

  private byte[] requireSha256(byte[] value, String name) {
    if (value == null || value.length != 32) {
      throw new IllegalArgumentException(name + " must contain exactly 32 bytes");
    }
    return value.clone();
  }

  private void assertMatchingHash(byte[] eventId, byte[] existing, byte[] observed) {
    if (!Arrays.equals(existing, observed)) {
      throw new DeterministicEventConflictException(HexFormat.of().formatHex(eventId));
    }
  }
}
