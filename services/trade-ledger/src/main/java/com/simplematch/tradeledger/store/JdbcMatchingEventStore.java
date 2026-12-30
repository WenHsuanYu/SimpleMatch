package com.simplematch.tradeledger.store;

import com.simplematch.config.delivery.KafkaMatchingReadCursor.ReadPosition;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.tradeledger.config.TradeLedgerMatchingTopologyProperties;
import com.simplematch.tradeledger.matching.MatchingEventPersistenceOutcome;
import java.util.Map;
import java.util.Set;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * Coordinates final Matching fact storage behind one transaction-owned Trade Ledger inbox boundary.
 *
 * <p>The caller's application transaction spans the inbox claim, immutable facts, order projection,
 * and consumer progress. Individual adapters expose only their own durable concern.
 */
@Repository
public class JdbcMatchingEventStore {
  private final MatchingEventInboxStore inboxStore;
  private final MatchingEventFactStore factStore;
  private final MatchingConsumerProgressStore progressStore;

  /** Creates the PostgreSQL final Matching Event storage facade from typed topology config. */
  @Autowired
  public JdbcMatchingEventStore(
      JdbcTemplate jdbcTemplate,
      PlatformTransactionManager transactionManager,
      TradeLedgerMatchingTopologyProperties topology) {
    this(jdbcTemplate, transactionManager, topology.topologyProfile());
  }

  /** Creates the PostgreSQL final Matching Event storage facade. */
  public JdbcMatchingEventStore(
      JdbcTemplate jdbcTemplate,
      PlatformTransactionManager transactionManager,
      MatchingTopologyProfile topologyProfile) {
    final JdbcOrderProjectionStore projectionStore =
        new JdbcOrderProjectionStore(jdbcTemplate);
    inboxStore = new MatchingEventInboxStore(jdbcTemplate);
    factStore = new MatchingEventFactStore(jdbcTemplate, projectionStore);
    progressStore = new MatchingConsumerProgressStore(
        jdbcTemplate, transactionManager, topologyProfile);
  }

  /** Persists business facts and a proven visible source predecessor in one DB transaction. */
  public MatchingEventPersistenceOutcome persistVerified(
      FinalMatchingEventEnvelope envelope, ReadPosition position, long receivedAtUnixMs) {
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
  public Map<Integer, Long> pinAndLoadPartitions(String topicId, Set<Integer> partitions) {
    return progressStore.pinAndLoadPartitions(topicId, partitions);
  }
}
