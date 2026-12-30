package com.simplematch.marketdata.store;

import com.simplematch.marketdata.store.JdbcSourceLedger.Checkpoint;
import com.simplematch.marketdata.store.JdbcSourceLedger.Generation;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import javax.sql.DataSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;

/**
 * Records and reads durable completed-day proof against verified final Matching boundaries.
 *
 * <p>Completion requires every selected partition's verified durable PostgreSQL checkpoint to match
 * the authoritative final Matching exclusive end offset; zero consumer lag or service health is
 * never a substitute.
 */
public final class CompletedDayProofService {
  private final JdbcSourceLedger ledger = new JdbcSourceLedger();
  private final JdbcClient jdbcClient;
  private final int queryTimeoutSeconds;

  /** Creates a proof service with the default JDBC query timeout. */
  public CompletedDayProofService(DataSource dataSource) {
    this(dataSource, JdbcTransactionDeadline.DEFAULT_QUERY_TIMEOUT);
  }

  /** Creates a proof service with a caller-configured JDBC query timeout. */
  public CompletedDayProofService(DataSource dataSource, Duration queryTimeout) {
    this.jdbcClient = JdbcClient.create(Objects.requireNonNull(dataSource, "dataSource"));
    this.queryTimeoutSeconds = JdbcTransactionDeadline.toQueryTimeoutSeconds(queryTimeout);
  }

  /** Paired Kafka topic identities for one approved trading day's commands and events streams. */
  public record TopicPair(String commandsTopicId, String eventsTopicId) {
    /** Requires non-null topic identities. */
    public TopicPair {
      Objects.requireNonNull(commandsTopicId, "commandsTopicId");
      Objects.requireNonNull(eventsTopicId, "eventsTopicId");
    }
  }

  /** Verified final Matching exclusive end offsets across every selected partition. */
  public record FinalMatchingBoundaries(
      LocalDate tradingDay,
      String tradingSessionId,
      String eventsTopicId,
      Map<Integer, Long> finalEndOffsets) {
    /** Validates non-null boundary metadata and non-negative per-partition end offsets. */
    public FinalMatchingBoundaries {
      Objects.requireNonNull(tradingDay, "tradingDay");
      if (tradingSessionId == null || tradingSessionId.isBlank()
          || eventsTopicId == null || !eventsTopicId.matches("[A-Za-z0-9_-]{22}")) {
        throw new IllegalArgumentException("Final Matching boundaries require valid identity");
      }
      finalEndOffsets = Map.copyOf(Objects.requireNonNull(finalEndOffsets, "finalEndOffsets"));
      if (finalEndOffsets.isEmpty()) {
        throw new IllegalArgumentException("Final Matching boundaries require partition offsets");
      }
      for (var entry : finalEndOffsets.entrySet()) {
        if (entry.getKey() == null || entry.getKey() < 0
            || entry.getValue() == null || entry.getValue() < 0) {
          throw new IllegalArgumentException("Final Matching boundary offset is invalid");
        }
      }
    }
  }

  /** Immutable per-partition checksum proof persisted for a completed trading day. */
  public static final class PartitionBoundaryProof {
    private final int partitionId;
    private final long finalNextOffset;
    private final byte[] prefixSha256;
    private final byte[] sourceProvenanceSha256;

    /** Stores defensive copies of the verified partition digests. */
    public PartitionBoundaryProof(
        int partitionId, long finalNextOffset, byte[] prefixSha256, byte[] sourceProvenanceSha256) {
      if (partitionId < 0 || finalNextOffset < 0
          || prefixSha256 == null || prefixSha256.length != 32
          || sourceProvenanceSha256 == null || sourceProvenanceSha256.length != 32) {
        throw new IllegalArgumentException("Invalid partition boundary proof");
      }
      this.partitionId = partitionId;
      this.finalNextOffset = finalNextOffset;
      this.prefixSha256 = prefixSha256.clone();
      this.sourceProvenanceSha256 = sourceProvenanceSha256.clone();
    }

    public int partitionId() {
      return partitionId;
    }

    public long finalNextOffset() {
      return finalNextOffset;
    }

    public byte[] prefixSha256() {
      return prefixSha256.clone();
    }

    public byte[] sourceProvenanceSha256() {
      return sourceProvenanceSha256.clone();
    }

    boolean matches(PartitionBoundaryProof other) {
      return partitionId == other.partitionId
          && finalNextOffset == other.finalNextOffset
          && Arrays.equals(prefixSha256, other.prefixSha256)
          && Arrays.equals(sourceProvenanceSha256, other.sourceProvenanceSha256);
    }

    @Override
    public boolean equals(Object other) {
      return this == other
          || (other instanceof PartitionBoundaryProof that && matches(that));
    }

    @Override
    public int hashCode() {
      int result = Objects.hash(partitionId, finalNextOffset);
      result = 31 * result + Arrays.hashCode(prefixSha256);
      result = 31 * result + Arrays.hashCode(sourceProvenanceSha256);
      return result;
    }
  }

  /** Durable completed-day proof usable by #382 source retirement and historical readers. */
  public record CompletedDayProof(
      Generation generation,
      TopicPair topics,
      long completedAtUnixMs,
      Map<Integer, PartitionBoundaryProof> partitions) {
    /** Copies the per-partition proof map defensively. */
    public CompletedDayProof {
      Objects.requireNonNull(generation, "generation");
      Objects.requireNonNull(topics, "topics");
      partitions = Map.copyOf(Objects.requireNonNull(partitions, "partitions"));
    }

    public LocalDate tradingDay() {
      return generation.artifactDay();
    }

    public String tradingSessionId() {
      return generation.tradingSessionId();
    }

    public UUID generationId() {
      return generation.id();
    }

    public String artifactSha256() {
      return generation.artifactSha256();
    }

    public String routingAlgorithmVersion() {
      return generation.routingAlgorithmVersion();
    }

    public String commandsTopicId() {
      return topics.commandsTopicId();
    }

    public String eventsTopicId() {
      return topics.eventsTopicId();
    }

    public int partitionCount() {
      return generation.partitionCount();
    }
  }

  /**
   * Verifies every partition checkpoint in a caller-owned READ_COMMITTED transaction against the
   * final Matching boundaries and persists the immutable completed-day proof.
   */
  public CompletedDayProof recordCompletedDay(
      Connection transaction, FinalMatchingBoundaries boundaries, long completedAtUnixMs)
      throws SQLException {
    Objects.requireNonNull(transaction, "caller transaction");
    Objects.requireNonNull(boundaries, "boundaries");
    if (transaction.getAutoCommit()) {
      throw new IllegalArgumentException("Completed-day proof requires a caller-owned transaction");
    }
    if (completedAtUnixMs < 0) {
      throw new IllegalArgumentException("completedAtUnixMs must not be negative");
    }
    JdbcSourceWriterLock.requireReadCommitted(transaction);
    final UUID lockedGeneration = JdbcSourceWriterLock.lockPartitionZero(transaction);
    final ActiveGeneration active = readActiveGeneration(transaction, lockedGeneration);
    requireMatchingGeneration(active, boundaries);

    final Map<Integer, PartitionBoundaryProof> verified = new LinkedHashMap<>();
    for (int partition = 0; partition < active.generation().partitionCount(); partition++) {
      final Long expectedEnd = boundaries.finalEndOffsets().get(partition);
      if (expectedEnd == null) {
        throw new IllegalStateException(
            "Final Matching boundaries are missing partition " + partition);
      }
      final Checkpoint checkpoint = ledger.verifyCheckpoint(transaction, partition);
      if (checkpoint.expectedNextOffset() != expectedEnd) {
        throw new IllegalStateException(
            "Market Data partition " + partition + " checkpoint "
                + checkpoint.expectedNextOffset()
                + " does not match final Matching boundary " + expectedEnd);
      }
      verified.put(partition, new PartitionBoundaryProof(
          partition,
          checkpoint.expectedNextOffset(),
          checkpoint.prefixSha256(),
          checkpoint.sourceProvenanceSha256()));
    }

    final Optional<CompletedDayProof> existing = findCompletedDayInTx(
        transaction, boundaries.tradingDay());
    if (existing.isPresent()) {
      requireMatchingExisting(existing.get(), active, verified);
      return existing.get();
    }

    insertCompletedDay(transaction, active, completedAtUnixMs, verified);
    return new CompletedDayProof(
        active.generation(), active.topics(), completedAtUnixMs, verified);
  }

  /** Returns the durable completed-day proof for one approved trading day, if finalized. */
  public Optional<CompletedDayProof> findCompletedDay(LocalDate tradingDay) {
    Objects.requireNonNull(tradingDay, "tradingDay");
    return jdbcClient.sql(
            """
            SELECT d.trading_day, d.trading_session_id, d.generation_id, d.artifact_sha256,
                   d.routing_algorithm_version, d.commands_topic_id, d.events_topic_id,
                   d.partition_count, d.completed_at_unix_ms,
                   p.partition_id, p.final_next_offset, p.prefix_sha256, p.source_provenance_sha256
            FROM market_data.market_data_completed_days d
            JOIN market_data.market_data_completed_day_partitions p
              ON p.trading_day = d.trading_day
            WHERE d.trading_day = :tradingDay
            ORDER BY p.partition_id
            """)
        .param("tradingDay", tradingDay)
        .withQueryTimeout(queryTimeoutSeconds)
        .query(CompletedDayProofService::readCompletedDayResultSet);
  }

  /** Returns all completed approved trading days within an inclusive date range. */
  public Set<LocalDate> findCompletedDays(LocalDate fromDay, LocalDate toDay) {
    Objects.requireNonNull(fromDay, "fromDay");
    Objects.requireNonNull(toDay, "toDay");
    final var days = jdbcClient.sql(
            """
            SELECT trading_day
            FROM market_data.market_data_completed_days
            WHERE trading_day BETWEEN :fromDay AND :toDay
            ORDER BY trading_day
            """)
        .param("fromDay", fromDay)
        .param("toDay", toDay)
        .withQueryTimeout(queryTimeoutSeconds)
        .query(LocalDate.class)
        .list();
    return Set.copyOf(new LinkedHashSet<>(days));
  }

  /** Returns the immediately preceding completed approved trading day before {@code tradingDay}. */
  public Optional<LocalDate> findImmediatelyPrecedingCompletedDay(LocalDate tradingDay) {
    Objects.requireNonNull(tradingDay, "tradingDay");
    return jdbcClient.sql(
            """
            SELECT trading_day
            FROM market_data.market_data_completed_days
            WHERE trading_day < :tradingDay
            ORDER BY trading_day DESC
            LIMIT 1
            """)
        .param("tradingDay", tradingDay)
        .withQueryTimeout(queryTimeoutSeconds)
        .query(LocalDate.class)
        .optional();
  }

  private record ActiveGeneration(Generation generation, TopicPair topics) {}

  private static ActiveGeneration readActiveGeneration(
      Connection transaction, UUID lockedGeneration) {
    return JdbcClient.create(new SingleConnectionDataSource(transaction, true))
        .sql(
            """
            SELECT generation_id, trading_session_id, artifact_day, artifact_sha256,
                   routing_algorithm_version, commands_topic_id, events_topic_id, partition_count
            FROM market_data.market_data_generation
            WHERE singleton = TRUE
            """)
        .query((rows, rowNum) -> {
          final UUID generationId = rows.getObject(1, UUID.class);
          if (!lockedGeneration.equals(generationId)) {
            throw new IllegalStateException(
                "Market Data source partition zero uses a stale generation");
          }
          final var generation = new Generation(
              generationId,
              rows.getString(2),
              rows.getObject(3, LocalDate.class),
              rows.getString(4),
              rows.getString(5),
              rows.getInt(8));
          final var topics = new TopicPair(rows.getString(6), rows.getString(7));
          return new ActiveGeneration(generation, topics);
        })
        .optional()
        .orElseThrow(
            () -> new IllegalStateException("Market Data active source generation is missing"));
  }

  private static void requireMatchingGeneration(
      ActiveGeneration active, FinalMatchingBoundaries boundaries) {
    final Generation gen = active.generation();
    if (!gen.artifactDay().equals(boundaries.tradingDay())
        || !gen.tradingSessionId().equals(boundaries.tradingSessionId())
        || !active.topics().eventsTopicId().equals(boundaries.eventsTopicId())
        || boundaries.finalEndOffsets().size() != gen.partitionCount()) {
      throw new IllegalStateException(
          "Final Matching boundaries do not match the pinned Market Data generation");
    }
  }

  private static Optional<CompletedDayProof> findCompletedDayInTx(
      Connection transaction, LocalDate tradingDay) {
    return JdbcClient.create(new SingleConnectionDataSource(transaction, true))
        .sql(
            """
            SELECT d.trading_day, d.trading_session_id, d.generation_id, d.artifact_sha256,
                   d.routing_algorithm_version, d.commands_topic_id, d.events_topic_id,
                   d.partition_count, d.completed_at_unix_ms,
                   p.partition_id, p.final_next_offset, p.prefix_sha256, p.source_provenance_sha256
            FROM market_data.market_data_completed_days d
            JOIN market_data.market_data_completed_day_partitions p
              ON p.trading_day = d.trading_day
            WHERE d.trading_day = ?
            ORDER BY p.partition_id
            """)
        .param(tradingDay)
        .query(CompletedDayProofService::readCompletedDayResultSet);
  }

  private static Optional<CompletedDayProof> readCompletedDayResultSet(ResultSet rows)
      throws SQLException {
    if (!rows.next()) {
      return Optional.empty();
    }
    final var generation = new Generation(
        rows.getObject(3, UUID.class),
        rows.getString(2),
        rows.getObject(1, LocalDate.class),
        rows.getString(4),
        rows.getString(5),
        rows.getInt(8));
    final var topics = new TopicPair(rows.getString(6), rows.getString(7));
    final long completedAtUnixMs = rows.getLong(9);
    final Map<Integer, PartitionBoundaryProof> partitions = new LinkedHashMap<>();
    do {
      final int partitionId = rows.getInt(10);
      partitions.put(partitionId, new PartitionBoundaryProof(
          partitionId,
          rows.getLong(11),
          rows.getBytes(12),
          rows.getBytes(13)));
    } while (rows.next());
    if (partitions.size() != generation.partitionCount()) {
      throw new IllegalStateException(
          "Completed-day proof for " + generation.artifactDay()
              + " is missing partition boundaries");
    }
    return Optional.of(new CompletedDayProof(
        generation, topics, completedAtUnixMs, partitions));
  }

  private static void requireMatchingExisting(
      CompletedDayProof existing,
      ActiveGeneration active,
      Map<Integer, PartitionBoundaryProof> verified) {
    if (!existing.generation().equals(active.generation())
        || !existing.topics().equals(active.topics())
        || existing.partitions().size() != verified.size()) {
      throw new IllegalStateException(
          "Existing completed-day proof conflicts with current generation");
    }
    for (var entry : verified.entrySet()) {
      final PartitionBoundaryProof stored = existing.partitions().get(entry.getKey());
      if (stored == null || !stored.matches(entry.getValue())) {
        throw new IllegalStateException(
            "Existing completed-day proof conflicts at partition " + entry.getKey());
      }
    }
  }

  private static void insertCompletedDay(
      Connection transaction,
      ActiveGeneration active,
      long completedAtUnixMs,
      Map<Integer, PartitionBoundaryProof> verified) {
    final Generation gen = active.generation();
    final var ds = new SingleConnectionDataSource(transaction, true);
    final int inserted =
        JdbcClient.create(ds)
            .sql(
                """
                INSERT INTO market_data.market_data_completed_days (
                  trading_day, trading_session_id, generation_id, artifact_sha256,
                  routing_algorithm_version, commands_topic_id, events_topic_id,
                  partition_count, completed_at_unix_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """)
            .params(
                gen.artifactDay(),
                gen.tradingSessionId(),
                gen.id(),
                gen.artifactSha256(),
                gen.routingAlgorithmVersion(),
                active.topics().commandsTopicId(),
                active.topics().eventsTopicId(),
                gen.partitionCount(),
                completedAtUnixMs)
            .update();
    if (inserted != 1) {
      throw new IllegalStateException("Completed-day proof insert did not persist one row");
    }
    final var batchArgs =
        verified.values().stream()
            .map(
                proof ->
                    new Object[] {
                      gen.artifactDay(),
                      proof.partitionId(),
                      proof.finalNextOffset(),
                      proof.prefixSha256(),
                      proof.sourceProvenanceSha256()
                    })
            .toList();
    new JdbcTemplate(ds)
        .batchUpdate(
            """
            INSERT INTO market_data.market_data_completed_day_partitions (
              trading_day, partition_id, final_next_offset, prefix_sha256, source_provenance_sha256
            ) VALUES (?, ?, ?, ?, ?)
            """,
            batchArgs);
  }
}
