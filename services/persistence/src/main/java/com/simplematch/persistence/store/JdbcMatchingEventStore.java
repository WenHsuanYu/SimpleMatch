package com.simplematch.persistence.store;

import com.simplematch.config.delivery.KafkaMatchingReadCursor.ReadPosition;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.persistence.matching.MatchingEventPersistenceOutcome;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

/**
 * Coordinates final Matching fact storage behind one transaction-owned Persistence inbox boundary.
 *
 * <p>The caller's application transaction spans the inbox claim, immutable facts, order projection,
 * and consumer progress. Individual adapters expose only their own durable concern.
 */
@Repository
public class JdbcMatchingEventStore {
  private final MatchingEventInboxStore inboxStore;
  private final MatchingEventFactStore factStore;
  private final MatchingConsumerProgressStore progressStore;

  /** Creates the PostgreSQL final Matching Event storage facade. */
  public JdbcMatchingEventStore(JdbcTemplate jdbcTemplate) {
    final JdbcMatchingOrderProjectionStore projectionStore =
        new JdbcMatchingOrderProjectionStore(jdbcTemplate);
    inboxStore = new MatchingEventInboxStore(jdbcTemplate);
    factStore = new MatchingEventFactStore(jdbcTemplate, projectionStore);
    progressStore = new MatchingConsumerProgressStore(jdbcTemplate);
  }

  /** Claims an event, persists every derived fact, and advances local partition progress. */
  public MatchingEventPersistenceOutcome persist(
      FinalMatchingEventEnvelope envelope,
      int kafkaPartition,
      long kafkaOffset,
      long receivedAtUnixMs) {
    final var position = new MatchingEventKafkaPosition(
        kafkaPartition, kafkaOffset, receivedAtUnixMs);
    final var outcome = persistFacts(envelope, receivedAtUnixMs);
    progressStore.completeRaw(position, outcome == MatchingEventPersistenceOutcome.DUPLICATE);
    return outcome;
  }

  /** Persists business facts and a proven visible source predecessor in one DB transaction. */
  public MatchingEventPersistenceOutcome persistVerified(
      FinalMatchingEventEnvelope envelope, ReadPosition position, long receivedAtUnixMs) {
    Objects.requireNonNull(position, "verified Kafka position");
    final var outcome = persistFacts(envelope, receivedAtUnixMs);
    progressStore.completeVerified(position, envelope.eventIdBytes(), receivedAtUnixMs,
        outcome == MatchingEventPersistenceOutcome.DUPLICATE);
    return outcome;
  }

  private MatchingEventPersistenceOutcome persistFacts(
      FinalMatchingEventEnvelope envelope, long receivedAtUnixMs) {
    final byte[] eventId = envelope.eventIdBytes();
    if (!inboxStore.claim(eventId, envelope.payloadSha256(), receivedAtUnixMs)) {
      return MatchingEventPersistenceOutcome.DUPLICATE;
    }
    factStore.persist(eventId, envelope.event());
    return MatchingEventPersistenceOutcome.APPLIED;
  }

  /** Returns durable last-processed offsets for the final-event consumer. */
  public Map<Integer, Long> loadLastProcessedOffsets() {
    return progressStore.loadLastProcessedOffsets();
  }

  /** Pins one durable source identity for the listener's assigned partitions. */
  public Map<Integer, Long> pinAndLoad(String topicId, Set<Integer> partitions) {
    return progressStore.pinAndLoad(topicId, partitions);
  }
}
