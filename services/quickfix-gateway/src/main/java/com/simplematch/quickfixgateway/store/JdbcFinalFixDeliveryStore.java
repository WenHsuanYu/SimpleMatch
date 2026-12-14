package com.simplematch.quickfixgateway.store;

import com.simplematch.config.delivery.KafkaMatchingReadCursor.ReadPosition;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.quickfixgateway.fix.FinalFixDeliveryIntent;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Coordinates the Gateway's final-event inbox, delivery ledger, and consumer progress adapters.
 *
 * <p>The application service owns the transaction that composes these adapters. This facade keeps
 * the existing Gateway boundary while each collaborator owns one durable concern.
 */
public class JdbcFinalFixDeliveryStore {
  private final JdbcTemplate jdbcTemplate;
  private final TransactionTemplate transactions;

  /**
   * Creates the Gateway-owned final-event persistence facade.
   *
   * <p>The facade owns its JDBC template configuration while sharing the caller's
   * transaction-participating data source.
   */
  public JdbcFinalFixDeliveryStore(JdbcTemplate jdbcTemplate) {
    final var dataSource = Objects.requireNonNull(jdbcTemplate.getDataSource());
    this.jdbcTemplate = new JdbcTemplate(dataSource);
    transactions = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
  }

  /** Claims exact raw final-event bytes or detects a conflicting reuse of the event identity. */
  public boolean claimInbox(FinalMatchingEventEnvelope envelope, long receivedAtUnixMs) {
    return FinalFixDeliveryInboxStore.claim(jdbcTemplate, envelope, receivedAtUnixMs);
  }

  /** Records all client report intents belonging to an already claimed final Matching Event. */
  public void recordDeliveryIntents(List<FinalFixDeliveryIntent> intents) {
    FinalFixDeliveryIntentStore.insertAll(jdbcTemplate, intents);
  }

  /** Advances Gateway-local final-event progress after the complete transaction is durable. */
  public void advanceProgress(int kafkaPartition, long kafkaOffset, long observedAtUnixMs) {
    FinalFixDeliveryProgressStore.advance(
        jdbcTemplate,
        new FinalFixDeliveryKafkaPosition(kafkaPartition, kafkaOffset, observedAtUnixMs));
  }

  /** Advances only a proven duplicate without regressing a previously committed offset. */
  public void advanceDuplicateProgress(
      int kafkaPartition, long kafkaOffset, long observedAtUnixMs) {
    FinalFixDeliveryProgressStore.advanceDuplicate(
        jdbcTemplate,
        new FinalFixDeliveryKafkaPosition(kafkaPartition, kafkaOffset, observedAtUnixMs));
  }

  /** Advances a pinned checkpoint after exact inbox validation, or accepts its exact retry. */
  public void advanceVerifiedProgress(
      ReadPosition position, FinalMatchingEventEnvelope envelope, long observedAtUnixMs,
      boolean duplicate) {
    FinalFixDeliveryProgressStore.advanceVerified(
        jdbcTemplate, position, envelope.eventIdBytes(), observedAtUnixMs, duplicate);
  }

  /** Returns durable last-processed offsets for the final-event consumer. */
  public Map<Integer, Long> loadLastProcessedOffsets() {
    return FinalFixDeliveryProgressStore.loadLastProcessedOffsets(jdbcTemplate);
  }

  /** Pins the entire Kafka topic instance atomically and returns assigned next offsets. */
  public Map<Integer, Long> pinAndLoad(String topicId, Set<Integer> partitions) {
    final var assigned = Set.copyOf(partitions);
    if (topicId == null || topicId.isBlank() || assigned.isEmpty()) {
      throw new IllegalArgumentException("Missing Gateway Kafka source identity");
    }
    if (assigned.stream().anyMatch(partition -> partition < 0
        || partition >= MatchingTopologyProfile.LOCAL_5_400.partitionCount())) {
      throw new IllegalArgumentException("Unexpected Gateway Kafka partition");
    }
    return Objects.requireNonNull(transactions.execute(
        ignored -> FinalFixDeliveryProgressStore.pinPartitions(jdbcTemplate, topicId, assigned)));
  }

  /** Returns a deterministic bounded batch of delivery intents that have not been socket-sent. */
  public List<FinalFixDeliveryIntent> findPending(int maximumBatchSize) {
    return FinalFixDeliveryIntentStore.findPending(jdbcTemplate, maximumBatchSize);
  }

  /** Marks one intent sent only after QuickFIX/J has accepted its at-least-once socket delivery. */
  public boolean markSent(String deliveryId, long sentAtUnixMs) {
    return FinalFixDeliveryIntentStore.markSent(jdbcTemplate, deliveryId, sentAtUnixMs);
  }

  /** Returns the oldest unsent intent time, or {@code null} when an idle market has no work. */
  public Long oldestPendingCreatedAtUnixMs() {
    return FinalFixDeliveryIntentStore.oldestPendingCreatedAtUnixMs(jdbcTemplate);
  }

  /** Returns the number of durable but not-yet-socket-sent report intents. */
  public long pendingIntentCount() {
    return FinalFixDeliveryIntentStore.pendingIntentCount(jdbcTemplate);
  }
}
