package com.simplematch.marketdataprojection.runtime;

import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.marketdataprojection.store.JdbcUnifiedMarketDataProjectionStore;
import java.time.Clock;
import java.util.Objects;
import org.springframework.transaction.support.TransactionOperations;

/**
 * Commits each Local source-backed projection transition before the Kafka listener may ACK.
 *
 * <p>Publication is deliberately outside this transaction boundary; the caller may fan out a
 * committed visible snapshot without blocking source progress on a slow subscriber.
 */
public final class UnifiedMarketDataProjectionService implements MarketDataProjectionHandler {
  private final JdbcUnifiedMarketDataProjectionStore store;
  private final TransactionOperations transactions;
  private final Clock clock;

  /** Creates the isolated Local transaction seam over the Unified PostgreSQL store. */
  public UnifiedMarketDataProjectionService(
      JdbcUnifiedMarketDataProjectionStore store, TransactionOperations transactions, Clock clock) {
    this.store = Objects.requireNonNull(store, "store");
    this.transactions = Objects.requireNonNull(transactions, "transactions");
    this.clock = Objects.requireNonNull(clock, "clock");
  }

  /** Persists a source position and any resulting visible snapshot in one PostgreSQL commit. */
  @Override
  public MarketDataProjectionResult project(
      FinalMatchingEventEnvelope envelope, int kafkaPartition, long kafkaOffset) {
    Objects.requireNonNull(envelope, "envelope");
    final long observedAtUnixMs = clock.millis();
    final MarketDataProjectionResult result =
        transactions.execute(
            ignored -> store.project(envelope, kafkaPartition, kafkaOffset, observedAtUnixMs));
    if (result == null) {
      throw new IllegalStateException("Unified Market Data transaction returned no outcome");
    }
    return result;
  }
}
