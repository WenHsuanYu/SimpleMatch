package com.simplematch.marketdatastreamer.stream;

import com.simplematch.contracts.marketdata.runtime.v1.MarketDataSnapshot;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.List;
import java.util.Objects;
import javax.sql.DataSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/** Owns the atomic comparison and persistence of the latest accepted instrument version. */
public final class MarketDataSnapshotAcceptanceService {
  private final JdbcMarketDataSnapshotStore store;
  private final TransactionTemplate transaction;

  /**
   * Creates the store and transaction manager over the same service-owned DataSource.
   *
   * @param dataSource managed pool for the Streamer's owner schema
   */
  public MarketDataSnapshotAcceptanceService(DataSource dataSource) {
    this.store = new JdbcMarketDataSnapshotStore(new JdbcTemplate(dataSource));
    this.transaction = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
    this.transaction.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
  }

  /** Returns the committed complete snapshot set for a subscription bootstrap. */
  public List<MarketDataSnapshot> latestSnapshots() {
    return store.loadLatest();
  }

  /**
   * Accepts a validated snapshot and its original wire bytes, returning only after commit.
   *
   * @param snapshot validated complete snapshot
   * @param payload original Kafka value
   * @return the durable comparison outcome
   */
  Outcome accept(MarketDataSnapshot snapshot, byte[] payload) {
    return Objects.requireNonNull(transaction.execute(status -> compareAndSave(snapshot, payload)));
  }

  private Outcome compareAndSave(MarketDataSnapshot incoming, byte[] payload) {
    if (store.insert(incoming, payload)) {
      requireRetainedIdentity(incoming);
      return Outcome.ACCEPTED;
    }
    final MarketDataSnapshot current = store.lock(incoming);
    final boolean sameIdentity = current.getEventId().equals(incoming.getEventId());
    final long sequence = incoming.getInstrumentSequence();
    final long currentSequence = current.getInstrumentSequence();
    if (sameIdentity || sequence == currentSequence) {
      return sameBusinessSnapshot(current, incoming) ? Outcome.DUPLICATE : Outcome.CONFLICT;
    }
    if (!rememberIdentity(incoming)) {
      return Outcome.CONFLICT;
    }
    if (sequence < currentSequence) {
      return Outcome.STALE;
    }
    // A V1 latest row may predate the identity receipt table. Preserve it before replacement.
    requireRetainedIdentity(current);
    store.replace(incoming, payload);
    return Outcome.ACCEPTED;
  }

  private boolean rememberIdentity(MarketDataSnapshot snapshot) {
    return store.rememberIdentity(snapshot.getEventId(), businessFingerprint(snapshot));
  }

  private void requireRetainedIdentity(MarketDataSnapshot snapshot) {
    if (!rememberIdentity(snapshot)) {
      throw new IllegalStateException("Inconsistent durable market-data identity fingerprint");
    }
  }

  /** Fingerprints canonical parsed V1 contents, excluding only the observation timestamp. */
  private static byte[] businessFingerprint(MarketDataSnapshot snapshot) {
    try {
      return MessageDigest.getInstance("SHA-256")
          .digest(snapshot.toBuilder().clearGeneratedAtUnixMs().build().toByteArray());
    } catch (NoSuchAlgorithmException unavailable) {
      throw new IllegalStateException("SHA-256 must be available", unavailable);
    }
  }

  /** Compares the business and provenance fields without observation time. */
  private static boolean sameBusinessSnapshot(
      MarketDataSnapshot current, MarketDataSnapshot incoming) {
    return current.toBuilder().clearGeneratedAtUnixMs().build()
        .equals(incoming.toBuilder().clearGeneratedAtUnixMs().build());
  }

  /** Distinguishes a newly committed version from records that must never be republished. */
  public enum Outcome {
    ACCEPTED,
    STALE,
    DUPLICATE,
    CONFLICT
  }
}
