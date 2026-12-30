package com.simplematch.quickfixgateway.store;

import com.simplematch.config.delivery.KafkaMatchingReadCursor.ReadPosition;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.quickfixgateway.fix.FixDeliveryIntent;
import com.simplematch.quickfixgateway.matching.FinalMatchingEventDelivery;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Coordinates the Gateway's final-event inbox, delivery ledger, and consumer progress adapters.
 *
 * <p>The application service owns the transaction that composes these adapters. This facade keeps
 * the existing Gateway boundary while each collaborator owns one durable concern.
 */
public class JdbcFixDeliveryStore {
  private final JdbcTemplate jdbcTemplate;
  private final JdbcClient jdbcClient;
  private final TransactionTemplate transactions;
  private final int partitionCount;
  private final JdbcDeliveryProgressStore progressStore;

  /** Creates the facade using the same transaction infrastructure as the event handler. */
  public JdbcFixDeliveryStore(
      JdbcTemplate jdbcTemplate, TransactionTemplate transactions,
      MatchingTopologyProfile profile) {
    this.jdbcTemplate = Objects.requireNonNull(jdbcTemplate);
    this.jdbcClient = JdbcClient.create(this.jdbcTemplate);
    this.transactions = Objects.requireNonNull(transactions);
    this.partitionCount = Objects.requireNonNull(profile).partitionCount();
    this.progressStore =
        new JdbcDeliveryProgressStore(this.jdbcTemplate, this.jdbcClient, this.partitionCount);
  }

  /** Claims exact raw final-event bytes or detects a conflicting reuse of the event identity. */
  public boolean claimInbox(FinalMatchingEventDelivery delivery, long receivedAtUnixMs) {
    requireSelectedPartition(delivery.sourcePartition());
    return JdbcDeliveryInboxStore.claim(jdbcClient, delivery, receivedAtUnixMs);
  }

  /** Records all client report intents belonging to an already claimed final Matching Event. */
  public void recordDeliveryIntents(List<FixDeliveryIntent> intents) {
    intents.forEach(intent -> requireSelectedPartition(intent.sourcePartition()));
    JdbcDeliveryIntentStore.insertAll(jdbcTemplate, intents);
  }

  /** Advances a pinned checkpoint after exact inbox validation, or accepts its exact retry. */
  public void advanceVerifiedProgress(
      ReadPosition position, byte[] eventIdBytes, long observedAtUnixMs, boolean duplicate) {
    requireSelectedPartition(position.partition());
    progressStore.advanceVerified(position, eventIdBytes, observedAtUnixMs, duplicate);
  }

  /** Returns durable last-processed offsets for the final-event consumer. */
  public Map<Integer, Long> loadCommittedOffsets() {
    final var offsets = progressStore.loadCommittedOffsets();
    offsets.keySet().forEach(this::requireSelectedPartition);
    return offsets;
  }

  /** Pins the entire Kafka topic instance atomically and returns assigned next offsets. */
  public Map<Integer, Long> pinAndLoadPartitions(String topicId, Set<Integer> partitions) {
    final var assigned = Set.copyOf(partitions);
    if (topicId == null || topicId.isBlank() || assigned.isEmpty()) {
      throw new IllegalArgumentException("Missing Gateway Kafka source identity");
    }
    assigned.forEach(this::requireSelectedPartition);
    return Objects.requireNonNull(transactions.execute(
        ignored -> progressStore.pinPartitions(topicId, assigned)));
  }

  /** Returns a deterministic bounded batch of delivery intents that have not been socket-sent. */
  public List<FixDeliveryIntent> findPending(int maximumBatchSize) {
    final var intents = JdbcDeliveryIntentStore.findPending(jdbcClient, maximumBatchSize);
    intents.forEach(intent -> requireSelectedPartition(intent.sourcePartition()));
    return intents;
  }

  /** Marks one intent sent only after QuickFIX/J has accepted its at-least-once socket delivery. */
  public boolean markSent(String eventId, UUID recipientOrderId, long sentAtUnixMs) {
    return JdbcDeliveryIntentStore.markSent(jdbcClient, eventId, recipientOrderId, sentAtUnixMs);
  }

  /** Returns the number of durable but not-yet-socket-sent report intents. */
  public long countPendingIntents() {
    return JdbcDeliveryIntentStore.countPendingIntents(jdbcClient);
  }

  private void requireSelectedPartition(int partition) {
    if (partition < 0 || partition >= partitionCount) {
      throw new IllegalArgumentException("Unexpected Gateway Kafka partition");
    }
  }
}
