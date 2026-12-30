package com.simplematch.riskservice.outbox;

import java.util.List;
import java.util.UUID;

/** Persists outbox records inside the owning business transaction. */
public interface OutboxRepository {
  /** Inserts one outbox record. */
  void insert(OutboxRecord record);

  /**
   * Inserts one stable-identity record unless its event has already been persisted.
   *
   * @return {@code true} when this call inserted the row, or {@code false} for an equivalent replay
   */
  default boolean insertIfAbsent(OutboxRecord record) {
    insert(record);
    return true;
  }

  /** Inserts a batch of stable-identity records and returns how many rows were newly inserted. */
  default int insertAllIfAbsent(List<OutboxRecord> records) {
    int inserted = 0;
    for (OutboxRecord record : records) {
      if (insertIfAbsent(record)) {
        inserted++;
      }
    }
    return inserted;
  }

  /**
   * Returns how many of the supplied deterministic command IDs exist in active outbox rows or
   * permanent CDC delivery observations.
   */
  int countExisting(List<UUID> commandIds);

  /**
   * Acquires the transaction-scoped session gate lock serializing barrier transitions against
   * concurrent new-order admissions.
   *
   * @param exclusive {@code true} for barrier publication; {@code false} for concurrent admissions
   */
  void lockSessionGate(boolean exclusive);
}
