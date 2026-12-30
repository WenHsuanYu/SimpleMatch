package com.simplematch.marketdata.store;

import com.simplematch.marketdata.store.JdbcSourceLedger.Generation;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;

/**
 * Authorized non-runtime transition that retires a proved, completed Market Data trading day's
 * transient daily state so the next approved trading day can pin a fresh generation (#385).
 *
 * <p>Permanent historical facts ({@code market_data_trades}, {@code market_data_completed_days},
 * and {@code market_data_completed_day_partitions}) are never deleted. Runtime principals are
 * rejected so {@code market_data_runtime} retains zero destructive authority over generations,
 * checkpoints, or source inbox rows.
 */
public final class DailyMarketDataTransition {
  private static final String RUNTIME_ROLE = "market_data_runtime";

  private DailyMarketDataTransition() {}

  /** Summary of the completed generation whose transient daily state was retired. */
  public record RetiredGeneration(
      UUID generationId,
      String tradingSessionId,
      LocalDate artifactDay,
      String commandsTopicId,
      String eventsTopicId) {}

  /**
   * Verifies that the active pinned generation for {@code expectedCompletedDay} matches its
   * durable {@link CompletedDayProofService} proof across every partition and atomically retires
   * only transient current-day tables in the caller's {@code READ_COMMITTED} transaction.
   */
  public static RetiredGeneration retireCompletedDay(
      Connection maintenanceTx, LocalDate expectedCompletedDay) throws SQLException {
    Objects.requireNonNull(maintenanceTx, "maintenanceTx");
    Objects.requireNonNull(expectedCompletedDay, "expectedCompletedDay");
    if (maintenanceTx.getAutoCommit()) {
      throw new IllegalArgumentException(
          "Market Data day transition requires a caller-owned transaction");
    }
    JdbcSourceWriterLock.requireReadCommitted(maintenanceTx);
    final JdbcClient db = JdbcClient.create(new SingleConnectionDataSource(maintenanceTx, true));
    requireNonRuntimePrincipal(db);

    final UUID lockedGeneration = JdbcSourceWriterLock.lockPartitionZero(maintenanceTx);
    final ActiveGeneration active = lockActiveGeneration(db, lockedGeneration);
    if (!active.generation().artifactDay().equals(expectedCompletedDay)) {
      throw new IllegalStateException(
          "Active Market Data generation day "
              + active.generation().artifactDay()
              + " does not match expected completed day "
              + expectedCompletedDay);
    }

    requireMatchingCompletedDayProof(db, active);
    deleteTransientDailyTables(db);
    return new RetiredGeneration(
        active.generation().id(),
        active.generation().tradingSessionId(),
        active.generation().artifactDay(),
        active.commandsTopicId(),
        active.eventsTopicId());
  }

  private static void requireNonRuntimePrincipal(JdbcClient db) {
    final boolean allowed =
        db.sql("SELECT session_user, current_user")
            .query((rows, rowNum) ->
                !RUNTIME_ROLE.equals(rows.getString(1)) && !RUNTIME_ROLE.equals(rows.getString(2)))
            .optional()
            .orElse(false);
    if (!allowed) {
      throw new IllegalStateException(
          "Market Data day transition requires a non-runtime maintenance principal");
    }
  }

  private static ActiveGeneration lockActiveGeneration(JdbcClient db, UUID lockedGeneration) {
    return db.sql(
            """
            SELECT generation_id, trading_session_id, artifact_day, artifact_sha256,
                   routing_algorithm_version, commands_topic_id, events_topic_id, partition_count
            FROM market_data.market_data_generation
            WHERE singleton = TRUE
            FOR UPDATE
            """)
        .query((rows, rowNum) -> {
          final UUID generationId = rows.getObject(1, UUID.class);
          if (!lockedGeneration.equals(generationId)) {
            throw new IllegalStateException(
                "Market Data partition zero progress uses a stale generation");
          }
          final var generation =
              new Generation(
                  generationId,
                  rows.getString(2),
                  rows.getObject(3, LocalDate.class),
                  rows.getString(4),
                  rows.getString(5),
                  rows.getInt(8));
          return new ActiveGeneration(generation, rows.getString(6), rows.getString(7));
        })
        .optional()
        .orElseThrow(
            () -> new IllegalStateException("Active Market Data generation is missing"));
  }

  private static void requireMatchingCompletedDayProof(JdbcClient db, ActiveGeneration active) {
    final Generation gen = active.generation();
    final boolean matches =
        db.sql(
                """
                SELECT trading_session_id, generation_id, artifact_sha256,
                       routing_algorithm_version, commands_topic_id, events_topic_id,
                       partition_count
                FROM market_data.market_data_completed_days
                WHERE trading_day = ?
                """)
            .param(gen.artifactDay())
            .query((rows, rowNum) ->
                gen.tradingSessionId().equals(rows.getString(1))
                    && gen.id().equals(rows.getObject(2, UUID.class))
                    && gen.artifactSha256().equals(rows.getString(3))
                    && gen.routingAlgorithmVersion().equals(rows.getString(4))
                    && active.commandsTopicId().equals(rows.getString(5))
                    && active.eventsTopicId().equals(rows.getString(6))
                    && gen.partitionCount() == rows.getInt(7))
            .optional()
            .orElseThrow(
                () ->
                    new IllegalStateException(
                        "Refusing Market Data day transition: completed-day proof is missing for "
                            + gen.artifactDay()));
    if (!matches) {
      throw new IllegalStateException(
          "Refusing Market Data day transition: completed-day proof disagrees with generation");
    }

    final Map<Integer, PartitionDigest> progress = loadLockedProgress(db, gen);
    final Map<Integer, PartitionDigest> proved = loadProvedPartitions(db, gen);
    if (progress.size() != gen.partitionCount() || proved.size() != gen.partitionCount()) {
      throw new IllegalStateException(
          "Refusing Market Data day transition: incomplete partition proof coverage");
    }
    for (int partition = 0; partition < gen.partitionCount(); partition++) {
      final PartitionDigest current = progress.get(partition);
      final PartitionDigest proof = proved.get(partition);
      if (current == null || proof == null || !current.matches(proof)) {
        throw new IllegalStateException(
            "Refusing Market Data day transition: partition "
                + partition
                + " progress disagrees with completed-day proof");
      }
    }
  }

  private static Map<Integer, PartitionDigest> loadLockedProgress(JdbcClient db, Generation gen) {
    final Map<Integer, PartitionDigest> map = new HashMap<>();
    db.sql(
            """
            SELECT partition_id, expected_next_offset, prefix_sha256,
                   source_provenance_sha256, generation_id
            FROM market_data.market_data_partition_progress
            ORDER BY partition_id
            FOR UPDATE
            """)
        .query(rows -> {
          if (!gen.id().equals(rows.getObject(5, UUID.class))) {
            throw new IllegalStateException("Partition progress references a stale generation");
          }
          map.put(
              rows.getInt(1),
              new PartitionDigest(rows.getLong(2), rows.getBytes(3), rows.getBytes(4)));
        });
    return map;
  }

  private static Map<Integer, PartitionDigest> loadProvedPartitions(JdbcClient db, Generation gen) {
    final Map<Integer, PartitionDigest> map = new HashMap<>();
    db.sql(
            """
            SELECT partition_id, final_next_offset, prefix_sha256, source_provenance_sha256
            FROM market_data.market_data_completed_day_partitions
            WHERE trading_day = ?
            ORDER BY partition_id
            """)
        .param(gen.artifactDay())
        .query(rows -> {
          map.put(
              rows.getInt(1),
              new PartitionDigest(rows.getLong(2), rows.getBytes(3), rows.getBytes(4)));
        });
    return map;
  }

  private static void deleteTransientDailyTables(JdbcClient db) {
    for (String sql :
        List.of(
            "DELETE FROM market_data.market_data_instrument_latest",
            "DELETE FROM market_data.market_data_order_book_entries",
            "DELETE FROM market_data.market_data_source_inbox",
            "DELETE FROM market_data.market_data_partition_progress",
            "DELETE FROM market_data.market_data_generation")) {
      db.sql(sql).update();
    }
  }

  private record ActiveGeneration(
      Generation generation, String commandsTopicId, String eventsTopicId) {}

  private static final class PartitionDigest {
    private final long nextOffset;
    private final byte[] prefixSha256;
    private final byte[] provenanceSha256;

    private PartitionDigest(long nextOffset, byte[] prefixSha256, byte[] provenanceSha256) {
      this.nextOffset = nextOffset;
      this.prefixSha256 = prefixSha256;
      this.provenanceSha256 = provenanceSha256;
    }

    private boolean matches(PartitionDigest other) {
      return nextOffset == other.nextOffset
          && Arrays.equals(prefixSha256, other.prefixSha256)
          && Arrays.equals(provenanceSha256, other.provenanceSha256);
    }
  }
}
