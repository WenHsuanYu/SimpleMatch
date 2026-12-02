package com.simplematch.marketdataprojection.unified.rebuild;

import com.simplematch.marketdataprojection.store.JdbcUnifiedMarketDataProjectionStore;
import com.simplematch.marketdataprojection.store.JdbcUnifiedMarketDataProjectionStore.SourceCheckpoint;
import java.time.Clock;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import org.springframework.transaction.support.TransactionOperations;

/** One-shot operator procedure to retire the current Unified projection generation. */
public final class UnifiedMarketDataRebuildService {
  private final UnifiedMarketDataRebuildQuiescence quiescence;
  private final UnifiedMarketDataRebuildSourceProof sourceProof;
  private final JdbcUnifiedMarketDataProjectionStore store;
  private final TransactionOperations transaction;
  private final Clock clock;
  private boolean attempted;

  /** Takes independently testable quiescence, source proof, and durable transaction seams. */
  public UnifiedMarketDataRebuildService(
      UnifiedMarketDataRebuildQuiescence quiescence,
      UnifiedMarketDataRebuildSourceProof sourceProof,
      JdbcUnifiedMarketDataProjectionStore store,
      TransactionOperations transaction,
      Clock clock) {
    this.quiescence = Objects.requireNonNull(quiescence, "quiescence");
    this.sourceProof = Objects.requireNonNull(sourceProof, "sourceProof");
    this.store = Objects.requireNonNull(store, "store");
    this.transaction = Objects.requireNonNull(transaction, "transaction");
    this.clock = Objects.requireNonNull(clock, "clock");
  }

  /**
   * Quiesces the current Pod, verifies retained source history, then atomically rotates generation.
   * The current Pod cannot resume its source listener, even if the proof or transaction fails.
   *
   * @return explicit operator action to recreate this Local Pod before serving new snapshots
   */
  public synchronized RebuildResponse rebuild() {
    if (attempted) {
      throw new IllegalStateException(
          "This Local Pod already attempted a Unified Market Data rebuild. "
              + "Recreate this Local Pod.");
    }
    attempted = true;
    quiescence.quiesce();
    final Map<Integer, SourceCheckpoint> original = new HashMap<>();
    for (int partition = 0; partition < 5; partition++) {
      original.put(partition, store.sourceCheckpoint(partition));
    }
    final long observedAt = clock.millis();
    // Verify the *business* Book transition history in the real PG schema without ever
    // committing a reset. A malformed-but-valid source event rolls everything back.
    transaction.executeWithoutResult(status -> {
      store.resetForVerifiedRebuild(observedAt);
      sourceProof.verifyAndReplay(original::get, record -> store.project(
          record.envelope(), record.partition(), record.offset(), observedAt));
      status.setRollbackOnly();
    });
    // Only a complete rollback-verified business replay authorizes the durable new generation.
    transaction.executeWithoutResult(
        ignored -> store.resetForVerifiedRebuild(observedAt));
    return new RebuildResponse(
        "RESTART_REQUIRED",
        "Recreate the Local Unified Market Data Pod. "
            + "The rebuild did not change Kafka consumer group offsets. "
            + "The rebuild cleared PostgreSQL projection data and source progress.");
  }

  /** A successful reset never indicates that the new source generation is already serving. */
  public record RebuildResponse(String status, String nextStep) {}
}
