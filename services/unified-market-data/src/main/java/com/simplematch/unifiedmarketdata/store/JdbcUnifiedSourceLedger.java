package com.simplematch.unifiedmarketdata.store;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.Objects;
import java.util.UUID;

/**
 * Source-backed five-partition PostgreSQL ledger for independently verified Matching records.
 *
 * <p>The caller owns a transaction that also includes the associated Book and complete Snapshot
 * mutation. This adapter never commits, acknowledges Kafka, or invents an initial source boundary.
 * A generation ID must be pinned by the upstream retained-source proof before offset zero is
 * delivered. The upstream transport validator must independently verify EventID against the
 * actual wire event and compute the payload SHA-256; this adapter fences their durable identity.
 */
public final class JdbcUnifiedSourceLedger {
  private static final int PARTITION_COUNT = 5;
  private static final int SHA256_BYTES = 32;

  /** Distinguishes an unprocessed physical record from idempotent source and business replays. */
  public enum Outcome {
    APPENDED, PHYSICAL_REPLAY, BUSINESS_REPLAY
  }

  /** A pinned source session, artifact, route and explicit projection generation. */
  public record Generation(UUID id, String tradingSessionId, LocalDate artifactDay,
                           String artifactSha256, String routingAlgorithmVersion) {
    /** Rejects any incomplete or non-canonical source generation identity. */
    public Generation {
      Objects.requireNonNull(id, "generation ID");
      Objects.requireNonNull(artifactDay, "artifact day");
      if (tradingSessionId == null || tradingSessionId.isBlank()
          || artifactSha256 == null || !artifactSha256.matches("[0-9a-f]{64}")
          || routingAlgorithmVersion == null || routingAlgorithmVersion.isBlank()) {
        throw new IllegalArgumentException("Incomplete Unified source generation");
      }
    }
  }

  /** One physical Kafka position whose exact source identity was validated before persistence. */
  public static final class SourceRecord {
    private final Generation generation;
    private final int partition;
    private final long offset;
    private final byte[] eventId;
    private final byte[] payloadSha256;
    private final long sourceInputOffset;
    private final long observedAtUnixMs;

    /** Validates source position and copies both SHA-256 identities. */
    public SourceRecord(Generation generation, int partition, long offset, byte[] eventId,
        byte[] payloadSha256, long sourceInputOffset, long observedAtUnixMs) {
      this.generation = Objects.requireNonNull(generation, "generation");
      requirePartition(partition);
      if (offset < 0 || offset == Long.MAX_VALUE || sourceInputOffset < 0
          || observedAtUnixMs < 0) {
        throw new IllegalArgumentException("Invalid Unified physical source position");
      }
      this.partition = partition;
      this.offset = offset;
      this.eventId = copySha256(eventId, "event ID");
      this.payloadSha256 = copySha256(payloadSha256, "payload SHA-256");
      this.sourceInputOffset = sourceInputOffset;
      this.observedAtUnixMs = observedAtUnixMs;
    }

    /** Source identity pinned before this record is processed. */
    public Generation generation() {
      return generation;
    }

    /** Exact physical matching.events partition. */
    public int partition() {
      return partition;
    }

    /** Exact physical Kafka offset within the selected partition. */
    public long offset() {
      return offset;
    }

    /** Original Matching command input position encoded into source identity. */
    public long sourceInputOffset() {
      return sourceInputOffset;
    }

    /** Nonnegative observation time for this source position. */
    public long observedAtUnixMs() {
      return observedAtUnixMs;
    }

    /** Immutable 32-byte Matching EventID copy. */
    public byte[] eventId() {
      return eventId.clone();
    }

    /** Immutable 32-byte validated source-payload hash copy. */
    public byte[] payloadSha256() {
      return payloadSha256.clone();
    }
  }

  /** Immutable durable offset and both source identity checksums in one pinned generation. */
  public static final class Checkpoint {
    private final long expectedNextOffset;
    private final byte[] prefixSha256;
    private final byte[] sourceProvenanceSha256;
    private final UUID generationId;

    /** Stores defensive copies of both committed digests. */
    public Checkpoint(long expectedNextOffset, byte[] prefixSha256,
        byte[] sourceProvenanceSha256, UUID generationId) {
      if (expectedNextOffset < 0) {
        throw new IllegalArgumentException("Negative Unified source checkpoint");
      }
      this.expectedNextOffset = expectedNextOffset;
      this.prefixSha256 = copySha256(prefixSha256, "committed prefix");
      this.sourceProvenanceSha256 = copySha256(
          sourceProvenanceSha256, "committed source provenance");
      this.generationId = Objects.requireNonNull(generationId, "checkpoint generation");
    }

    /** Zero before the first committed record in a pinned generation. */
    public long expectedNextOffset() {
      return expectedNextOffset;
    }

    /** Exact retained-history SHA-256 prefix, defensively copied. */
    public byte[] prefixSha256() {
      return prefixSha256.clone();
    }

    /** Exact source-input provenance digest, defensively copied. */
    public byte[] sourceProvenanceSha256() {
      return sourceProvenanceSha256.clone();
    }

    /** Generation ID pinned in PostgreSQL for this checkpoint. */
    public UUID generationId() {
      return generationId;
    }

    private boolean matches(long next, byte[] prefix, byte[] provenance) {
      return expectedNextOffset == next
          && Arrays.equals(prefixSha256, prefix)
          && Arrays.equals(sourceProvenanceSha256, provenance);
    }
  }

  /**
   * Atomically pins an independently proved Kafka boundary and five empty progress checkpoints.
   *
   * <p>Source verification must have finished before this transaction begins. This method does
   * not contact Kafka, commit the transaction or acknowledge any source offset.
   */
  public void pinVerifiedGeneration(Connection transaction, VerifiedSourceBoundary proof)
      throws SQLException {
    requireTransaction(transaction);
    UnifiedSourceWriterLock.requireReadCommitted(transaction);
    VerifiedSourcePinStore.pin(transaction, Objects.requireNonNull(proof, "verified boundary"));
  }

  /**
   * Writes one source record without committing the caller's PostgreSQL transaction.
   *
   * <p>Any exception is fatal for this transaction: the caller must roll back. Business effects,
   * if any, must be applied only for APPENDED, in the same transaction, before the caller commits.
   */
  public Outcome append(Connection transaction, SourceRecord record) throws SQLException {
    return append(transaction, record, record.offset());
  }

  // Only an ordered, verified Kafka read/replay may supply an earlier cursor.
  Outcome append(Connection transaction, SourceRecord record, long priorNextOffset)
      throws SQLException {
    requireTransaction(transaction);
    UnifiedSourceWriterLock.requireReadCommitted(transaction);
    Objects.requireNonNull(record, "source record");
    if (priorNextOffset < 0 || priorNextOffset > record.offset()) {
      throw new IllegalArgumentException("Invalid verified source cursor");
    }
    // This durable progress row serializes all five partitions and cross-partition EventIDs.
    // Runtime has UPDATE here, but only SELECT/INSERT on immutable source generation.
    final UUID progressGeneration = UnifiedSourceWriterLock.lock(transaction);
    final UUID active = lockGeneration(transaction, record);
    if (!progressGeneration.equals(active)) {
      throw new IllegalStateException("Unified source partition zero uses a stale generation");
    }
    // Replay audit is deliberately separate: scanning the complete Inbox here is O(N^2).
    final Checkpoint checkpoint = SourcePosition.readCommittedProgress(
        transaction, record.partition(), active);
    if (record.offset() < checkpoint.expectedNextOffset()) {
      SourcePosition.requireMatchingPhysicalReplay(transaction, record, active);
      return Outcome.PHYSICAL_REPLAY;
    }
    if (priorNextOffset != checkpoint.expectedNextOffset()) {
      throw new IllegalStateException("Unified physical source offset gap at partition "
          + record.partition() + ": expected " + checkpoint.expectedNextOffset()
          + ", observed " + record.offset());
    }
    final boolean duplicateBusiness = SourcePosition.hasPreviousEventId(
        transaction, record, active);
    SourcePosition.insertSource(transaction, record, active);
    SourcePosition.advanceProgress(transaction, record, checkpoint, active);
    return duplicateBusiness ? Outcome.BUSINESS_REPLAY : Outcome.APPENDED;
  }

  /**
   * Reconstructs the complete retained Inbox prefix and rejects missing, rewritten, or stale rows.
   * The caller must run this before trusting a cold-start/rebalance checkpoint. An entirely fresh
   * schema has no proven boundary and fails closed; a partition with no rows in an active
   * generation has expected-next offset zero.
   */
  public Checkpoint checkpoint(Connection transaction, int partition) throws SQLException {
    requireTransaction(transaction);
    requirePartition(partition);
    // Cold source proofs use one REPEATABLE READ MVCC snapshot; a READ COMMITTED
    // caller instead serializes with writers before inspecting the complete Inbox.
    final int isolation = transaction.getTransactionIsolation();
    final UUID lockedGeneration;
    if (isolation == Connection.TRANSACTION_READ_COMMITTED) {
      lockedGeneration = UnifiedSourceWriterLock.lock(transaction);
    } else if (isolation == Connection.TRANSACTION_REPEATABLE_READ) {
      lockedGeneration = null;
    } else {
      throw new IllegalArgumentException("Unsupported Unified checkpoint transaction isolation");
    }
    final UUID active;
    try (var sql = transaction.prepareStatement(
        "SELECT generation_id FROM unified_market_data.unified_generation "
            + "WHERE singleton=TRUE");
        var rows = sql.executeQuery()) {
      if (!rows.next()) {
        throw new IllegalStateException(
            "Unified source generation is missing: verify retained boundary before first append");
      }
      active = rows.getObject(1, UUID.class);
    }
    if (lockedGeneration != null && !lockedGeneration.equals(active)) {
      throw new IllegalStateException("Unified source partition zero uses a stale generation");
    }
    return SourcePosition.verifyRetainedCheckpoint(transaction, partition, active);
  }

  private static UUID lockGeneration(Connection connection, SourceRecord record)
      throws SQLException {
    final Generation requested = record.generation();
    try (var sql = connection.prepareStatement(
        """
        SELECT generation_id, trading_session_id, artifact_day,
               artifact_sha256, routing_algorithm_version
        FROM unified_market_data.unified_generation
        WHERE singleton=TRUE
        """);
        var rows = sql.executeQuery()) {
      if (!rows.next()
          || !requested.id().equals(rows.getObject(1, UUID.class))
          || !requested.tradingSessionId().equals(rows.getString(2))
          || !requested.artifactDay().equals(rows.getObject(3, LocalDate.class))
          || !requested.artifactSha256().equals(rows.getString(4))
          || !requested.routingAlgorithmVersion().equals(rows.getString(5))) {
        throw new IllegalStateException(
            "Unified source generation is not verified and pinned, or identity is fenced");
      }
    }
    return requested.id();
  }

  /** Groups exact physical source SQL and its replay proof behind the public ledger seam. */
  private static final class SourcePosition {
    private static Checkpoint readCommittedProgress(
        Connection connection, int partition, UUID generation)
        throws SQLException {
      final long expected;
      final byte[] committedPrefix;
      final byte[] committedProvenance;
      final UUID checkpointGeneration;
      try (var sql = connection.prepareStatement(
          """
          SELECT expected_next_offset, prefix_sha256, source_provenance_sha256, generation_id
          FROM unified_market_data.unified_partition_progress
          WHERE partition_id=?
          """)) {
        sql.setInt(1, partition);
        try (var rows = sql.executeQuery()) {
          if (rows.next()) {
            expected = rows.getLong(1);
            committedPrefix = rows.getBytes(2);
            committedProvenance = rows.getBytes(3);
            checkpointGeneration = rows.getObject(4, UUID.class);
          } else {
            throw new IllegalStateException(
                "Verified Unified source partition progress is missing");
          }
        }
      }
      if (!Objects.equals(generation, checkpointGeneration)) {
        throw new IllegalStateException("Unified source checkpoint uses a stale generation");
      }
      return new Checkpoint(expected, committedPrefix, committedProvenance, generation);
    }

    private static Checkpoint verifyRetainedCheckpoint(
        Connection connection, int partition, UUID generation) throws SQLException {
      final Checkpoint checkpoint = readCommittedProgress(connection, partition, generation);
      final long expected = checkpoint.expectedNextOffset();
      long next = 0L;
      byte[] actualPrefix = new byte[SHA256_BYTES];
      byte[] actualProvenance = new byte[SHA256_BYTES];
      try (var sql = connection.prepareStatement(
          """
          SELECT offset_value, event_id, payload_sha256, source_input_offset, generation_id
          FROM unified_market_data.unified_source_inbox
          WHERE partition_id=?
          ORDER BY offset_value
          """)) {
        sql.setInt(1, partition);
        sql.setFetchSize(256);
        try (var rows = sql.executeQuery()) {
          while (rows.next()) {
            final long offset = rows.getLong(1);
            if (offset < next || offset >= expected
                || !Objects.equals(generation, rows.getObject(5, UUID.class))) {
              throw new IllegalStateException("Unified source Inbox is gapped or stale");
            }
            actualPrefix = nextPrefix(actualPrefix, offset, rows.getBytes(2), rows.getBytes(3));
            actualProvenance = nextProvenance(actualProvenance, offset, rows.getBytes(2),
                rows.getBytes(3), rows.getLong(4));
            next = Math.addExact(offset, 1L);
          }
        }
      }
      if (!checkpoint.matches(next, actualPrefix, actualProvenance)) {
        throw new IllegalStateException("Unified source Inbox differs from durable checkpoint");
      }
      return new Checkpoint(expected, actualPrefix, actualProvenance, generation);
    }

    private static void requireMatchingPhysicalReplay(
        Connection connection, SourceRecord record, UUID generation) throws SQLException {
      try (var sql = connection.prepareStatement(
          """
          SELECT event_id, payload_sha256, source_input_offset, generation_id
          FROM unified_market_data.unified_source_inbox
          WHERE partition_id=? AND offset_value=?
          """)) {
        sql.setInt(1, record.partition());
        sql.setLong(2, record.offset());
        try (var rows = sql.executeQuery()) {
          if (!rows.next() || !Arrays.equals(record.eventId(), rows.getBytes(1))
              || !Arrays.equals(record.payloadSha256(), rows.getBytes(2))
              || record.sourceInputOffset() != rows.getLong(3)
              || !generation.equals(rows.getObject(4, UUID.class))) {
            throw new IllegalStateException("Unified physical source replay identity conflicts");
          }
        }
      }
    }

    private static boolean hasPreviousEventId(
        Connection connection, SourceRecord record, UUID generation) throws SQLException {
      boolean found = false;
      try (var sql = connection.prepareStatement(
          """
          SELECT payload_sha256, source_input_offset, generation_id
          FROM unified_market_data.unified_source_inbox
          WHERE event_id=?
          """)) {
        sql.setBytes(1, record.eventId());
        try (var rows = sql.executeQuery()) {
          while (rows.next()) {
            if (!Arrays.equals(record.payloadSha256(), rows.getBytes(1))
                || record.sourceInputOffset() != rows.getLong(2)
                || !generation.equals(rows.getObject(3, UUID.class))) {
              throw new IllegalStateException("Unified EventID maps to conflicting source payload");
            }
            found = true;
          }
        }
      }
      return found;
    }

    private static void insertSource(Connection connection, SourceRecord record, UUID generation)
        throws SQLException {
      try (var sql = connection.prepareStatement(
          """
          INSERT INTO unified_market_data.unified_source_inbox (
            partition_id, offset_value, event_id, payload_sha256,
            source_input_offset, generation_id, received_at_unix_ms)
          VALUES (?, ?, ?, ?, ?, ?, ?)
          """)) {
        sql.setInt(1, record.partition());
        sql.setLong(2, record.offset());
        sql.setBytes(3, record.eventId());
        sql.setBytes(4, record.payloadSha256());
        sql.setLong(5, record.sourceInputOffset());
        sql.setObject(6, generation);
        sql.setLong(7, record.observedAtUnixMs());
        if (sql.executeUpdate() != 1) {
          throw new IllegalStateException("Unified source Inbox insert did not persist one record");
        }
      }
    }

    private static void advanceProgress(
        Connection connection, SourceRecord record, Checkpoint checkpoint, UUID generation)
        throws SQLException {
      final byte[] prefix = nextPrefix(checkpoint.prefixSha256(), record.offset(),
          record.eventId(), record.payloadSha256());
      final byte[] provenance = nextProvenance(checkpoint.sourceProvenanceSha256(), record.offset(),
          record.eventId(), record.payloadSha256(), record.sourceInputOffset());
      try (var sql = connection.prepareStatement(
          """
          UPDATE unified_market_data.unified_partition_progress
          SET expected_next_offset=?, prefix_sha256=?,
              source_provenance_sha256=?, updated_at_unix_ms=?
          WHERE partition_id=? AND generation_id=? AND expected_next_offset=?
          """)) {
        sql.setLong(1, record.offset() + 1L);
        sql.setBytes(2, prefix);
        sql.setBytes(3, provenance);
        sql.setLong(4, record.observedAtUnixMs());
        sql.setInt(5, record.partition());
        sql.setObject(6, generation);
        sql.setLong(7, checkpoint.expectedNextOffset());
        if (sql.executeUpdate() != 1) {
          throw new IllegalStateException("Unified source progress lost generation or offset");
        }
      }
    }
  }

  private static byte[] nextPrefix(
      byte[] prefix, long offset, byte[] eventId, byte[] payloadSha256) {
    final var digest = sha256();
    digest.update(prefix);
    updateOffset(digest, offset);
    digest.update(eventId);
    return digest.digest(payloadSha256);
  }

  private static byte[] nextProvenance(byte[] previous, long offset, byte[] eventId,
      byte[] payloadSha256, long sourceInputOffset) {
    final var digest = sha256();
    digest.update(previous);
    updateOffset(digest, offset);
    digest.update(eventId);
    digest.update(payloadSha256);
    updateOffset(digest, sourceInputOffset);
    return digest.digest();
  }

  private static void updateOffset(MessageDigest digest, long offset) {
    for (int shift = 56; shift >= 0; shift -= 8) {
      digest.update((byte) (offset >>> shift));
    }
  }

  private static MessageDigest sha256() {
    try {
      return MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException unavailable) {
      throw new IllegalStateException(
          "SHA-256 is required for Unified source history", unavailable);
    }
  }

  private static void requireTransaction(Connection connection) throws SQLException {
    Objects.requireNonNull(connection, "caller transaction");
    if (connection.getAutoCommit()) {
      throw new IllegalArgumentException("Unified source ledger requires caller-owned transaction");
    }
  }

  private static void requirePartition(int partition) {
    if (partition < 0 || partition >= PARTITION_COUNT) {
      throw new IllegalArgumentException("Unified source partition must be 0 through 4");
    }
  }

  private static byte[] copySha256(byte[] bytes, String label) {
    if (bytes == null || bytes.length != SHA256_BYTES) {
      throw new IllegalArgumentException("Unified " + label + " must contain 32 bytes");
    }
    return bytes.clone();
  }
}
