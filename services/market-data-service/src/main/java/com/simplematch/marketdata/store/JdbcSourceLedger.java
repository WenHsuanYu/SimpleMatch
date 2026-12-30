package com.simplematch.marketdata.store;

import com.simplematch.marketreference.MatchingTopologyProfile;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;

/**
 * Source-backed PostgreSQL ledger for independently verified Matching records.
 */
public final class JdbcSourceLedger {
  private static final int SHA256_BYTES = 32;

  /** Distinguishes an unprocessed physical record from idempotent source and business replays. */
  public enum Outcome {
    APPENDED, PHYSICAL_REPLAY, BUSINESS_REPLAY
  }

  /** A pinned source session, artifact, route and explicit projection generation. */
  public record Generation(UUID id, String tradingSessionId, LocalDate artifactDay,
                           String artifactSha256, String routingAlgorithmVersion,
                           int partitionCount) {
    /** Rejects any incomplete or non-canonical source generation identity. */
    public Generation {
      Objects.requireNonNull(id, "generation ID");
      Objects.requireNonNull(artifactDay, "artifact day");
      MatchingTopologyProfile.fromPartitionCount(partitionCount);
      if (tradingSessionId == null || tradingSessionId.isBlank()
          || artifactSha256 == null || !artifactSha256.matches("[0-9a-f]{64}")
          || routingAlgorithmVersion == null || routingAlgorithmVersion.isBlank()) {
        throw new IllegalArgumentException("Incomplete Market Data source generation");
      }
    }
  }

  /** Physical Kafka position and observation metadata for one source record. */
  public record PhysicalOffset(
      int partition, long offset, long sourceInputOffset, long observedAtUnixMs) {
    /** Rejects negative or overflow-sentinel offsets and negative timestamps. */
    public PhysicalOffset {
      if (offset < 0 || offset == Long.MAX_VALUE || sourceInputOffset < 0
          || observedAtUnixMs < 0) {
        throw new IllegalArgumentException("Invalid Market Data physical source position");
      }
    }
  }

  /** Immutable 20-byte event key and 32-byte payload SHA-256 digest. */
  public static final class EventFingerprint {
    private final byte[] eventId;
    private final byte[] payloadSha256;

    /** Validates lengths and defensively copies both byte arrays. */
    public EventFingerprint(byte[] eventId, byte[] payloadSha256) {
      this.eventId = copyEventKey(eventId, "event ID");
      this.payloadSha256 = copySha256(payloadSha256, "payload SHA-256");
    }

    /** Returns a defensive copy of the 20-byte event key. */
    public byte[] eventId() {
      return eventId.clone();
    }

    /** Returns a defensive copy of the 32-byte payload SHA-256 digest. */
    public byte[] payloadSha256() {
      return payloadSha256.clone();
    }

    @Override
    public boolean equals(Object other) {
      if (this == other) {
        return true;
      }
      if (!(other instanceof EventFingerprint that)) {
        return false;
      }
      return Arrays.equals(eventId, that.eventId)
          && Arrays.equals(payloadSha256, that.payloadSha256);
    }

    @Override
    public int hashCode() {
      return 31 * Arrays.hashCode(eventId) + Arrays.hashCode(payloadSha256);
    }
  }

  /** One physical Kafka position whose exact source identity was validated before persistence. */
  public static final class SourceRecord {
    private final Generation generation;
    private final PhysicalOffset position;
    private final EventFingerprint fingerprint;

    /** Validates source position against generation topology and stores immutable fingerprints. */
    public SourceRecord(
        Generation generation, PhysicalOffset position, EventFingerprint fingerprint) {
      this.generation = Objects.requireNonNull(generation, "generation");
      this.position = Objects.requireNonNull(position, "position");
      requirePartition(position.partition(), generation.partitionCount());
      this.fingerprint = Objects.requireNonNull(fingerprint, "fingerprint");
    }

    public Generation generation() {
      return generation;
    }

    public int partition() {
      return position.partition();
    }

    public long offset() {
      return position.offset();
    }

    public long sourceInputOffset() {
      return position.sourceInputOffset();
    }

    public long observedAtUnixMs() {
      return position.observedAtUnixMs();
    }

    public byte[] eventId() {
      return fingerprint.eventId();
    }

    public byte[] payloadSha256() {
      return fingerprint.payloadSha256();
    }

    EventFingerprint fingerprint() {
      return fingerprint;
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
        throw new IllegalArgumentException("Negative Market Data source checkpoint");
      }
      this.expectedNextOffset = expectedNextOffset;
      this.prefixSha256 = copySha256(prefixSha256, "committed prefix");
      this.sourceProvenanceSha256 = copySha256(
          sourceProvenanceSha256, "committed source provenance");
      this.generationId = Objects.requireNonNull(generationId, "checkpoint generation");
    }

    public long expectedNextOffset() {
      return expectedNextOffset;
    }

    public byte[] prefixSha256() {
      return prefixSha256.clone();
    }

    public byte[] sourceProvenanceSha256() {
      return sourceProvenanceSha256.clone();
    }

    public UUID generationId() {
      return generationId;
    }

    private boolean matches(long next, byte[] prefix, byte[] provenance) {
      return expectedNextOffset == next
          && Arrays.equals(prefixSha256, prefix)
          && Arrays.equals(sourceProvenanceSha256, provenance);
    }
  }

  /** Atomically pins an independently proved Kafka boundary and all selected progress checkpoints. */
  public void pin(Connection transaction, VerifiedSourceBoundary proof)
      throws SQLException {
    requireTransaction(transaction);
    JdbcSourceWriterLock.requireReadCommitted(transaction);
    JdbcVerifiedSourcePinStore.pin(
        transaction, Objects.requireNonNull(proof, "verified boundary"));
  }

  /** Writes one source record without committing the caller's PostgreSQL transaction. */
  public Outcome append(Connection transaction, SourceRecord record) throws SQLException {
    return append(transaction, record, record.offset());
  }

  Outcome append(Connection transaction, SourceRecord record, long priorNextOffset)
      throws SQLException {
    requireTransaction(transaction);
    JdbcSourceWriterLock.requireReadCommitted(transaction);
    Objects.requireNonNull(record, "source record");
    if (priorNextOffset < 0 || priorNextOffset > record.offset()) {
      throw new IllegalArgumentException("Invalid verified source cursor");
    }
    final UUID progressGeneration = JdbcSourceWriterLock.lockPartitionZero(transaction);
    final UUID active = lockGeneration(transaction, record);
    if (!progressGeneration.equals(active)) {
      throw new IllegalStateException("Market Data source partition zero uses a stale generation");
    }
    final Checkpoint checkpoint = SourcePosition.readCommittedProgress(
        transaction, record.partition(), active);
    if (record.offset() < checkpoint.expectedNextOffset()) {
      SourcePosition.requireMatchingPhysicalReplay(transaction, record, active);
      return Outcome.PHYSICAL_REPLAY;
    }
    if (priorNextOffset != checkpoint.expectedNextOffset()) {
      throw new IllegalStateException("Market Data physical source offset gap at partition "
          + record.partition() + ": expected " + checkpoint.expectedNextOffset()
          + ", observed " + record.offset());
    }
    final boolean duplicateBusiness = SourcePosition.hasPreviousEventId(
        transaction, record, active);
    SourcePosition.insertSource(transaction, record, active);
    SourcePosition.advanceProgress(transaction, record, checkpoint, active);
    return duplicateBusiness ? Outcome.BUSINESS_REPLAY : Outcome.APPENDED;
  }

  /** Reconstructs the complete retained Inbox prefix and rejects missing, rewritten, or stale rows. */
  public Checkpoint verifyCheckpoint(Connection transaction, int partition) throws SQLException {
    requireTransaction(transaction);
    final int isolation = transaction.getTransactionIsolation();
    final UUID lockedGeneration;
    if (isolation == Connection.TRANSACTION_READ_COMMITTED) {
      lockedGeneration = JdbcSourceWriterLock.lockPartitionZero(transaction);
    } else if (isolation == Connection.TRANSACTION_REPEATABLE_READ) {
      lockedGeneration = null;
    } else {
      throw new IllegalArgumentException(
          "Unsupported Market Data checkpoint transaction isolation");
    }
    final UUID active =
        JdbcClient.create(new SingleConnectionDataSource(transaction, true))
            .sql(
                "SELECT generation_id, partition_count FROM market_data.market_data_generation "
                    + "WHERE singleton=TRUE")
            .query((rows, rowNum) -> {
              final UUID id = rows.getObject(1, UUID.class);
              requirePartition(partition, rows.getInt(2));
              return id;
            })
            .optional()
            .orElseThrow(
                () ->
                    new IllegalStateException(
                        "Market Data source generation is missing: verify retained boundary "
                            + "before first append"));
    if (lockedGeneration != null && !lockedGeneration.equals(active)) {
      throw new IllegalStateException("Market Data source partition zero uses a stale generation");
    }
    return SourcePosition.verifyRetainedCheckpoint(transaction, partition, active);
  }

  private static UUID lockGeneration(Connection connection, SourceRecord record) {
    final Generation requested = record.generation();
    final boolean matches =
        JdbcClient.create(new SingleConnectionDataSource(connection, true))
            .sql(
                """
                SELECT generation_id, trading_session_id, artifact_day,
                       artifact_sha256, routing_algorithm_version, partition_count
                FROM market_data.market_data_generation
                WHERE singleton=TRUE
                """)
            .query((rows, rowNum) ->
                requested.id().equals(rows.getObject(1, UUID.class))
                    && requested.tradingSessionId().equals(rows.getString(2))
                    && requested.artifactDay().equals(rows.getObject(3, LocalDate.class))
                    && requested.artifactSha256().equals(rows.getString(4))
                    && requested.routingAlgorithmVersion().equals(rows.getString(5))
                    && requested.partitionCount() == rows.getInt(6))
            .optional()
            .orElse(false);
    if (!matches) {
      throw new IllegalStateException(
          "Market Data source generation is not verified and pinned, or identity is fenced");
    }
    return requested.id();
  }

  private static final class SourcePosition {
    private static Checkpoint readCommittedProgress(
        Connection connection, int partition, UUID generation) {
      final Checkpoint checkpoint =
          JdbcClient.create(new SingleConnectionDataSource(connection, true))
              .sql(
                  """
                  SELECT expected_next_offset, prefix_sha256, source_provenance_sha256,
                         generation_id
                  FROM market_data.market_data_partition_progress
                  WHERE partition_id=?
                  """)
              .param(partition)
              .query((rows, rowNum) -> {
                final UUID checkpointGeneration = rows.getObject(4, UUID.class);
                if (!Objects.equals(generation, checkpointGeneration)) {
                  throw new IllegalStateException(
                      "Market Data source checkpoint uses a stale generation");
                }
                return new Checkpoint(rows.getLong(1), rows.getBytes(2), rows.getBytes(3),
                    generation);
              })
              .optional()
              .orElseThrow(
                  () ->
                      new IllegalStateException(
                          "Verified Market Data source partition progress is missing"));
      return checkpoint;
    }

    private static Checkpoint verifyRetainedCheckpoint(
        Connection connection, int partition, UUID generation) {
      final Checkpoint checkpoint = readCommittedProgress(connection, partition, generation);
      final long expected = checkpoint.expectedNextOffset();
      final AtomicLong next = new AtomicLong();
      final AtomicReference<byte[]> actualPrefix =
          new AtomicReference<>(new byte[SHA256_BYTES]);
      final AtomicReference<byte[]> actualProvenance =
          new AtomicReference<>(new byte[SHA256_BYTES]);
      final var jdbc = new JdbcTemplate(new SingleConnectionDataSource(connection, true));
      jdbc.setFetchSize(256);
      JdbcClient.create(jdbc)
          .sql(
              """
              SELECT offset_value, event_id, payload_sha256, source_input_offset, generation_id
              FROM market_data.market_data_source_inbox
              WHERE partition_id=?
              ORDER BY offset_value
              """)
          .param(partition)
          .query(rows -> {
            final long offset = rows.getLong(1);
            if (offset < next.get() || offset >= expected
                || !Objects.equals(generation, rows.getObject(5, UUID.class))) {
              throw new IllegalStateException("Market Data source Inbox is gapped or stale");
            }
            final var fingerprint = new EventFingerprint(rows.getBytes(2), rows.getBytes(3));
            actualPrefix.set(nextPrefix(actualPrefix.get(), offset, fingerprint));
            actualProvenance.set(
                nextProvenance(actualProvenance.get(), offset, fingerprint, rows.getLong(4)));
            next.set(Math.addExact(offset, 1L));
          });
      if (!checkpoint.matches(next.get(), actualPrefix.get(), actualProvenance.get())) {
        throw new IllegalStateException("Market Data source Inbox differs from durable checkpoint");
      }
      return new Checkpoint(expected, actualPrefix.get(), actualProvenance.get(), generation);
    }

    private static void requireMatchingPhysicalReplay(
        Connection connection, SourceRecord record, UUID generation) {
      final boolean matches =
          JdbcClient.create(new SingleConnectionDataSource(connection, true))
              .sql(
                  """
                  SELECT event_id, payload_sha256, source_input_offset, generation_id
                  FROM market_data.market_data_source_inbox
                  WHERE partition_id=? AND offset_value=?
                  """)
              .params(record.partition(), record.offset())
              .query((rows, rowNum) ->
                  Arrays.equals(record.eventId(), rows.getBytes(1))
                      && Arrays.equals(record.payloadSha256(), rows.getBytes(2))
                      && record.sourceInputOffset() == rows.getLong(3)
                      && generation.equals(rows.getObject(4, UUID.class)))
              .optional()
              .orElse(false);
      if (!matches) {
        throw new IllegalStateException("Market Data physical source replay identity conflicts");
      }
    }

    private static boolean hasPreviousEventId(
        Connection connection, SourceRecord record, UUID generation) {
      final AtomicBoolean found = new AtomicBoolean();
      JdbcClient.create(new SingleConnectionDataSource(connection, true))
          .sql(
              """
              SELECT payload_sha256, source_input_offset, generation_id
              FROM market_data.market_data_source_inbox
              WHERE event_id=?
              """)
          .param(record.eventId())
          .query(rows -> {
            if (!Arrays.equals(record.payloadSha256(), rows.getBytes(1))
                || record.sourceInputOffset() != rows.getLong(2)
                || !generation.equals(rows.getObject(3, UUID.class))) {
              throw new IllegalStateException(
                  "Market Data EventID maps to conflicting source payload");
            }
            found.set(true);
          });
      return found.get();
    }

    private static void insertSource(Connection connection, SourceRecord record, UUID generation) {
      final int inserted =
          JdbcClient.create(new SingleConnectionDataSource(connection, true))
              .sql(
                  """
                  INSERT INTO market_data.market_data_source_inbox (
                    partition_id, offset_value, event_id, payload_sha256,
                    source_input_offset, generation_id, received_at_unix_ms)
                  VALUES (?, ?, ?, ?, ?, ?, ?)
                  """)
              .params(
                  record.partition(),
                  record.offset(),
                  record.eventId(),
                  record.payloadSha256(),
                  record.sourceInputOffset(),
                  generation,
                  record.observedAtUnixMs())
              .update();
      if (inserted != 1) {
        throw new IllegalStateException(
            "Market Data source Inbox insert did not persist one record");
      }
    }

    private static void advanceProgress(
        Connection connection, SourceRecord record, Checkpoint checkpoint, UUID generation) {
      final byte[] prefix =
          nextPrefix(checkpoint.prefixSha256(), record.offset(), record.fingerprint());
      final byte[] provenance = nextProvenance(
          checkpoint.sourceProvenanceSha256(),
          record.offset(),
          record.fingerprint(),
          record.sourceInputOffset());
      final int updated =
          JdbcClient.create(new SingleConnectionDataSource(connection, true))
              .sql(
                  """
                  UPDATE market_data.market_data_partition_progress
                  SET expected_next_offset=?, prefix_sha256=?,
                      source_provenance_sha256=?, updated_at_unix_ms=?
                  WHERE partition_id=? AND generation_id=? AND expected_next_offset=?
                  """)
              .params(
                  record.offset() + 1L,
                  prefix,
                  provenance,
                  record.observedAtUnixMs(),
                  record.partition(),
                  generation,
                  checkpoint.expectedNextOffset())
              .update();
      if (updated != 1) {
        throw new IllegalStateException("Market Data source progress lost generation or offset");
      }
    }
  }

  private static byte[] nextPrefix(byte[] prefix, long offset, EventFingerprint fingerprint) {
    final var digest = sha256();
    digest.update(prefix);
    updateOffset(digest, offset);
    digest.update(fingerprint.eventId);
    return digest.digest(fingerprint.payloadSha256);
  }

  private static byte[] nextProvenance(
      byte[] previous, long offset, EventFingerprint fingerprint, long sourceInputOffset) {
    final var digest = sha256();
    digest.update(previous);
    updateOffset(digest, offset);
    digest.update(fingerprint.eventId);
    digest.update(fingerprint.payloadSha256);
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
          "SHA-256 is required for Market Data source history", unavailable);
    }
  }

  private static void requireTransaction(Connection connection) throws SQLException {
    Objects.requireNonNull(connection, "caller transaction");
    if (connection.getAutoCommit()) {
      throw new IllegalArgumentException(
          "Market Data source ledger requires caller-owned transaction");
    }
  }

  private static void requirePartition(int partition, int partitionCount) {
    if (partition < 0 || partition >= partitionCount) {
      throw new IllegalArgumentException("Market Data source partition is outside pinned topology");
    }
  }

  private static byte[] copyEventKey(byte[] bytes, String label) {
    if (bytes == null || bytes.length != 20) {
      throw new IllegalArgumentException("Market Data " + label + " must contain 20 bytes");
    }
    return bytes.clone();
  }

  private static byte[] copySha256(byte[] bytes, String label) {
    if (bytes == null || bytes.length != SHA256_BYTES) {
      throw new IllegalArgumentException("Market Data " + label + " must contain 32 bytes");
    }
    return bytes.clone();
  }
}
