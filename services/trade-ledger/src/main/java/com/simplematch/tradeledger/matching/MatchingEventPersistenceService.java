package com.simplematch.tradeledger.matching;

import com.simplematch.config.delivery.KafkaMatchingReadCursor.ReadPosition;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.tradeledger.store.JdbcMatchingEventStore;
import java.time.Clock;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Owns the all-local transaction for Trade Ledger's final Matching Event effects. */
@Service
public class MatchingEventPersistenceService implements MatchingEventPersistenceHandler {
  private final JdbcMatchingEventStore store;
  private final Clock clock;

  /** Creates the service-owned transaction boundary. */
  public MatchingEventPersistenceService(JdbcMatchingEventStore store, Clock clock) {
    this.store = store;
    this.clock = clock;
  }

  /** Commits a verified visible Kafka position with the immutable matching facts. */
  @Override
  @Transactional
  public MatchingEventPersistenceOutcome persistVerified(
      FinalMatchingEventEnvelope envelope, ReadPosition position) {
    return store.persistVerified(envelope, position, clock.millis());
  }
}
