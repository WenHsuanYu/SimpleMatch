package com.simplematch.marketdataprojection.store;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.simplematch.contracts.common.v2.Side;
import com.simplematch.contracts.marketdata.runtime.v1.MarketDataSnapshot;
import com.simplematch.contracts.matching.runtime.v1.DeterministicEventConflictException;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.MatchingEvent;
import com.simplematch.contracts.matching.runtime.v1.OrderRested;
import com.simplematch.contracts.matching.runtime.v1.OrderTerminal;
import com.simplematch.contracts.matching.runtime.v1.TradeExecuted;
import com.simplematch.marketdataprojection.runtime.LastTrade;
import com.simplematch.marketdataprojection.runtime.MarketDataProjectionResult;
import com.simplematch.marketdataprojection.runtime.MarketDataSnapshotView;
import com.simplematch.marketdataprojection.runtime.PriceLevel;
import com.simplematch.marketdataprojection.unified.source.UnifiedSourceHistoryFingerprint;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Isolated Local source-backed PostgreSQL projection, independent from legacy CDC and Redis.
 *
 * <p>Every call must run in its caller-owned PostgreSQL transaction. A locked generation row
 * serializes the five Local source partitions, pins source history identity, and protects the
 * first-offset and per-instrument transitions across concurrent consumer threads.
 *
 * <p>Source offset zero is only the event-topic boundary. A separate startup gate must prove the
 * retained matching.commands Open Barrier and complete source history before enabling this writer.
 */
public final class JdbcUnifiedMarketDataProjectionStore {
  private static final int LOCAL_PARTITIONS = 5;
  private final JdbcTemplate jdbc;
  private final GenerationState generations;
  private final SourceState positions;
  private final SnapshotProjection projection;

  /** Creates an isolated JDBC adapter for the additive Unified Flyway V6 schema. */
  public JdbcUnifiedMarketDataProjectionStore(JdbcTemplate jdbc) {
    this.jdbc = Objects.requireNonNull(jdbc, "jdbc");
    this.generations = new GenerationState(jdbc);
    this.positions = new SourceState(jdbc);
    this.projection = new SnapshotProjection(jdbc);
  }

  /**
   * Atomically accepts one contiguous source record and, if visible, its complete latest view.
   *
   * <p>An identical replay at a persisted physical offset is a no-op. A duplicated event at a new
   * contiguous physical offset advances the source ledger without replaying its business effect.
   */
  public MarketDataProjectionResult project(
      FinalMatchingEventEnvelope envelope,
      int partition,
      long offset,
      long observedAtUnixMs) {
    Objects.requireNonNull(envelope, "envelope");
    requireTransaction();
    requireSourcePosition(envelope, partition, offset, observedAtUnixMs);
    final Generation generation = generations.lockGeneration(envelope, observedAtUnixMs);
    final Progress checkpoint = positions.progress(partition, generation.id());
    final Long expectedNext = checkpoint == null ? null : checkpoint.expectedNext();
    final SourceIdentity existing = positions.inboxAt(partition, offset);
    if (existing != null) {
      positions.requireMatchingSource(existing, envelope);
      if (expectedNext == null || offset >= expectedNext) {
        throw new IllegalStateException(
            "The PostgreSQL source Inbox has no checkpoint or contains an offset at or after "
                + "the expected-next offset");
      }
      return MarketDataProjectionResult.duplicate();
    }
    positions.requireNextOffset(offset, expectedNext, partition);
    final MarketDataProjectionResult result =
        positions.hasBusinessIdentity(envelope)
            ? MarketDataProjectionResult.duplicate()
            : projection.applyBusinessEvent(
                envelope, partition, offset, observedAtUnixMs, generation.id());
    positions.commitSourcePosition(
        envelope, partition, offset, observedAtUnixMs, generation.id(), checkpoint);
    return result;
  }

  /** Reads the latest complete, committed protobuf snapshot for every known instrument. */
  public List<MarketDataSnapshot> latestSnapshots() {
    return jdbc.query(
        """
        SELECT snapshot_payload
        FROM market_data_projection.unified_instrument_latest
        ORDER BY venue_mic, symbol
        """,
        (row, ignored) -> decodeSnapshot(row.getBytes(1)));
  }

  /**
   * Returns the exact committed PostgreSQL source position for Kafka partition assignment.
   *
   * <p>Zero means this partition has never committed a source record in the active generation.
   * Kafka group offsets are not authoritative for this service.
   */
  public long nextSourceOffset(int partition) {
    return generations.nextSourceOffset(partition);
  }

  /** Immutable source-prefix checksum at the active generation's durable checkpoint. */
  public SourceCheckpoint sourceCheckpoint(int partition) {
    final SourceCheckpoint checkpoint = generations.sourceCheckpoint(partition);
    final ByteString provenance = positions.requireInboxPrefix(partition, checkpoint);
    return new SourceCheckpoint(checkpoint.expectedNext(), checkpoint.prefixSha256(), provenance);
  }

  /** Zero means that the partition has not yet committed a source event. */
  public record SourceCheckpoint(
      long expectedNext, ByteString prefixSha256, ByteString sourceProvenanceSha256) {
    /** Preserves the legacy two-argument checkpoint contract for standalone source proofs. */
    public SourceCheckpoint(long expectedNext, ByteString prefixSha256) {
      this(expectedNext, prefixSha256, ByteString.EMPTY);
    }

    /** Source checkpoint fingerprints are exact SHA-256 values, never nullable sentinels. */
    public SourceCheckpoint {
      if (expectedNext < 0 || Objects.requireNonNull(prefixSha256).size() != 32) {
        throw new IllegalArgumentException(
            "The source checkpoint offset must be non-negative and its SHA-256 prefix "
                + "must contain 32 bytes");
      }
      if (Objects.requireNonNull(sourceProvenanceSha256).size() != 0
          && sourceProvenanceSha256.size() != 32) {
        throw new IllegalArgumentException(
            "The source provenance SHA-256 value must contain 32 bytes or be empty");
      }
      prefixSha256 = ByteString.copyFrom(prefixSha256.toByteArray());
      sourceProvenanceSha256 = ByteString.copyFrom(sourceProvenanceSha256.toByteArray());
    }

    @Override
    public ByteString prefixSha256() {
      return ByteString.copyFrom(prefixSha256.toByteArray());
    }

    @Override
    public ByteString sourceProvenanceSha256() {
      return ByteString.copyFrom(sourceProvenanceSha256.toByteArray());
    }
  }

  /**
   * Changes projection history only after an external operator has proved complete retention,
   * quiesced all writers, and closed the old gRPC streams.
   *
   * <p>This operation preserves the pinned session/artifact/routing identity and atomically
   * rotates the generation. It cannot independently prove matching.commands Open Barriers.
   */
  public void resetForVerifiedRebuild(long observedAtUnixMs) {
    generations.resetForVerifiedRebuild(observedAtUnixMs);
  }

  private static void requireTransaction() {
    if (!TransactionSynchronizationManager.isActualTransactionActive()) {
      throw new IllegalStateException("Unified projection requires a PostgreSQL transaction");
    }
  }

  private static void requireSourcePosition(
      FinalMatchingEventEnvelope envelope, int partition, long offset, long observedAtUnixMs) {
    requireLocalPartition(partition);
    if (envelope.event().getPartitionId() != partition
        || offset < 0 || offset == Long.MAX_VALUE || observedAtUnixMs < 0) {
      throw new IllegalArgumentException(
          "The Matching Event partition, Kafka offset, or observation time is invalid "
              + "for Local 5/400");
    }
  }

  private static void requireLocalPartition(int partition) {
    if (partition < 0 || partition >= LOCAL_PARTITIONS) {
      throw new IllegalArgumentException("Unified partition is outside Local topology");
    }
  }

  private static MarketDataSnapshot decodeSnapshot(byte[] payload) {
    try {
      return MarketDataSnapshot.parseFrom(payload);
    } catch (InvalidProtocolBufferException invalid) {
      throw new IllegalStateException("Corrupted Unified complete Snapshot", invalid);
    }
  }

  private static final class GenerationState {
    private final JdbcTemplate jdbc;

    private GenerationState(JdbcTemplate jdbc) {
      this.jdbc = jdbc;
    }

    private Generation lockGeneration(FinalMatchingEventEnvelope envelope, long observedAtUnixMs) {
      final MatchingEvent event = envelope.event();
      final UUID proposedId = UUID.randomUUID();
      jdbc.update(
          """
          INSERT INTO market_data_projection.unified_generation (
            singleton, generation_id, trading_session_id, artifact_day, artifact_sha256,
            routing_algorithm_version, created_at_unix_ms
          ) VALUES (TRUE, ?, ?, ?, ?, ?, ?)
          ON CONFLICT (singleton) DO NOTHING
          """,
          proposedId,
          event.getTradingSessionId(),
          LocalDate.parse(event.getArtifactIdentity().getTradingDay()),
          event.getArtifactIdentity().getContentSha256(),
          event.getRoutingAlgorithmVersion(),
          observedAtUnixMs);
      final Generation generation =
          jdbc.queryForObject(
              """
              SELECT generation_id, trading_session_id, artifact_day,
                     artifact_sha256, routing_algorithm_version
              FROM market_data_projection.unified_generation
              WHERE singleton = TRUE
              FOR UPDATE
              """,
              (row, ignored) ->
                  new Generation(
                      row.getObject(1, UUID.class),
                      row.getString(2),
                      row.getDate(3).toLocalDate(),
                      row.getString(4),
                      row.getString(5)));
      if (generation == null
          || !generation.session().equals(event.getTradingSessionId())
          || !generation.artifactDay().equals(
              LocalDate.parse(event.getArtifactIdentity().getTradingDay()))
          || !generation.artifactHash().equals(event.getArtifactIdentity().getContentSha256())
          || !generation.routingVersion().equals(event.getRoutingAlgorithmVersion())) {
        throw new IllegalStateException(
            "The Matching Event session, artifact, or routing version differs from "
                + "the active PostgreSQL generation");
      }
      return generation;
    }

    private long nextSourceOffset(int partition) {
      return sourceCheckpoint(partition).expectedNext();
    }

    private SourceCheckpoint sourceCheckpoint(int partition) {
      requireLocalPartition(partition);
      final List<ProgressWithActiveGeneration> rows =
          jdbc.query(
              """
              SELECT p.expected_next_offset, p.prefix_sha256, p.generation_id, g.generation_id
              FROM market_data_projection.unified_partition_progress p
              LEFT JOIN market_data_projection.unified_generation g ON g.singleton = TRUE
              WHERE p.partition_id = ?
              """,
              (row, ignored) ->
                  new ProgressWithActiveGeneration(
                      row.getLong(1),
                      ByteString.copyFrom(row.getBytes(2)),
                      row.getObject(3, UUID.class),
                      row.getObject(4, UUID.class)),
              partition);
      if (rows.isEmpty()) {
        return new SourceCheckpoint(
            0L, ByteString.copyFrom(UnifiedSourceHistoryFingerprint.empty()));
      }
      final ProgressWithActiveGeneration progress = rows.getFirst();
      if (progress.activeGenerationId() == null
          || !progress.generationId().equals(progress.activeGenerationId())) {
        throw new IllegalStateException("Unified checkpoint belongs to a different generation");
      }
      return new SourceCheckpoint(progress.expectedNext(), progress.prefixSha256());
    }

    private void resetForVerifiedRebuild(long observedAtUnixMs) {
      requireTransaction();
      if (observedAtUnixMs < 0) {
        throw new IllegalArgumentException("Unified rebuild time must be nonnegative");
      }
      final List<UUID> current =
          jdbc.query(
              """
              SELECT generation_id
              FROM market_data_projection.unified_generation
              WHERE singleton = TRUE
              FOR UPDATE
              """,
              (row, ignored) -> row.getObject(1, UUID.class));
      if (current.size() != 1) {
        throw new IllegalStateException("Unified rebuild requires a pinned source generation");
      }
      jdbc.update("DELETE FROM market_data_projection.unified_source_inbox");
      jdbc.update("DELETE FROM market_data_projection.unified_instrument_latest");
      jdbc.update("DELETE FROM market_data_projection.unified_order_book_entries");
      jdbc.update("DELETE FROM market_data_projection.unified_partition_progress");
      final int replaced =
          jdbc.update(
              """
              UPDATE market_data_projection.unified_generation
              SET generation_id = ?, created_at_unix_ms = ?
              WHERE singleton = TRUE AND generation_id = ?
              """,
              UUID.randomUUID(),
              observedAtUnixMs,
              current.getFirst());
      if (replaced != 1) {
        throw new IllegalStateException(
            "PostgreSQL did not update the expected Unified Market Data generation");
      }
    }

  }

  private static final class SourceState {
    private static final int INBOX_PAGE_SIZE = 512;
    private final JdbcTemplate jdbc;

    private SourceState(JdbcTemplate jdbc) {
      this.jdbc = jdbc;
    }

    private ByteString requireInboxPrefix(int partition, SourceCheckpoint checkpoint) {
      long expectedOffset = 0L;
      byte[] fingerprint = UnifiedSourceHistoryFingerprint.empty();
      byte[] provenance = UnifiedSourceHistoryFingerprint.empty();
      List<InboxProofRow> page;
      do {
        page = jdbc.query(
            """
            SELECT i.offset_value, i.event_id, i.payload_sha256,
                   i.source_input_offset, i.generation_id, g.generation_id
            FROM market_data_projection.unified_source_inbox i
            LEFT JOIN market_data_projection.unified_generation g ON g.singleton = TRUE
            WHERE i.partition_id = ? AND i.offset_value >= ?
            ORDER BY i.offset_value LIMIT ?
            """,
            (row, ignored) -> new InboxProofRow(
                row.getLong(1), ByteString.copyFrom(row.getBytes(2)),
                ByteString.copyFrom(row.getBytes(3)), row.getLong(4),
                row.getObject(5, UUID.class), row.getObject(6, UUID.class)),
            partition, expectedOffset, INBOX_PAGE_SIZE);
        for (InboxProofRow record : page) {
          record.requirePosition(partition, expectedOffset, checkpoint.expectedNext());
          fingerprint = UnifiedSourceHistoryFingerprint.advance(
              fingerprint, record.eventId().toByteArray(), record.payloadSha256().toByteArray());
          provenance = UnifiedSourceHistoryFingerprint.advanceWithSourceInputOffset(
              provenance, record.eventId().toByteArray(), record.payloadSha256().toByteArray(),
              record.sourceInputOffset());
          expectedOffset = Math.addExact(expectedOffset, 1L);
        }
      } while (page.size() == INBOX_PAGE_SIZE);
      if (expectedOffset != checkpoint.expectedNext()
          || !Arrays.equals(fingerprint, checkpoint.prefixSha256().toByteArray())) {
        throw new IllegalStateException(
            "The PostgreSQL source Inbox does not match the committed checkpoint at partition "
                + partition);
      }
      return ByteString.copyFrom(provenance);
    }

    private static void requireNextOffset(long offset, Long expectedNext, int partition) {
      if (offset != (expectedNext == null ? 0L : expectedNext)) {
        throw new IllegalStateException(
            "Kafka offset does not match the PostgreSQL expected-next offset for partition "
                + partition + ". Expected " + (expectedNext == null ? 0L : expectedNext)
                + ", observed " + offset);
      }
    }

    private void commitSourcePosition(
        FinalMatchingEventEnvelope envelope, int partition, long offset,
        long observedAtUnixMs, UUID generationId, Progress checkpoint) {
      insertSourcePosition(envelope, partition, offset, observedAtUnixMs, generationId);
      final byte[] preceding = checkpoint == null
          ? UnifiedSourceHistoryFingerprint.empty() : checkpoint.prefixSha256().toByteArray();
      final byte[] fingerprint = UnifiedSourceHistoryFingerprint.advance(
          preceding, envelope.eventIdBytes(), envelope.payloadSha256());
      advanceProgress(partition, offset + 1L, observedAtUnixMs, generationId, fingerprint);
    }

    private Progress progress(int partition, UUID generationId) {
      final List<Progress> progress =
          jdbc.query(
              """
              SELECT expected_next_offset, prefix_sha256, generation_id
              FROM market_data_projection.unified_partition_progress
              WHERE partition_id = ?
              FOR UPDATE
              """,
              (row, ignored) ->
                  new Progress(row.getLong(1),
                      ByteString.copyFrom(row.getBytes(2)), row.getObject(3, UUID.class)),
              partition);
      if (progress.isEmpty()) {
        return null;
      }
      final Progress current = progress.getFirst();
      if (!generationId.equals(current.generationId())) {
        throw new IllegalStateException("Unified progress belongs to another generation");
      }
      return current;
    }

    private SourceIdentity inboxAt(int partition, long offset) {
      final List<SourceIdentity> rows =
          jdbc.query(
              """
              SELECT event_id, payload_sha256
              FROM market_data_projection.unified_source_inbox
              WHERE partition_id = ? AND offset_value = ?
              """,
              (row, ignored) ->
                  new SourceIdentity(
                      ByteString.copyFrom(row.getBytes(1)),
                      ByteString.copyFrom(row.getBytes(2))),
              partition,
              offset);
      return rows.isEmpty() ? null : rows.getFirst();
    }

    private boolean hasBusinessIdentity(FinalMatchingEventEnvelope envelope) {
      final List<byte[]> hashes =
          jdbc.query(
              """
              SELECT payload_sha256
              FROM market_data_projection.unified_source_inbox
              WHERE event_id = ?
              """,
              (row, ignored) -> row.getBytes(1),
              envelope.eventIdBytes());
      hashes.forEach(hash -> requireMatchingHash(hash, envelope));
      return !hashes.isEmpty();
    }

    private void requireMatchingSource(
        SourceIdentity observed, FinalMatchingEventEnvelope envelope) {
      if (!observed.eventId().equals(ByteString.copyFrom(envelope.eventIdBytes()))) {
        throw new IllegalStateException("Unified source position changed event identity");
      }
      if (!observed.hash().equals(ByteString.copyFrom(envelope.payloadSha256()))) {
        throw new DeterministicEventConflictException(envelope.eventIdHex());
      }
    }

    private static void requireMatchingHash(byte[] existing, FinalMatchingEventEnvelope envelope) {
      if (!Arrays.equals(existing, envelope.payloadSha256())) {
        throw new DeterministicEventConflictException(envelope.eventIdHex());
      }
    }

    private void insertSourcePosition(
        FinalMatchingEventEnvelope envelope,
        int partition,
        long offset,
        long observedAtUnixMs,
        UUID generationId) {
      jdbc.update(
          """
          INSERT INTO market_data_projection.unified_source_inbox (
            partition_id, offset_value, event_id, payload_sha256, source_input_offset,
            generation_id, received_at_unix_ms
          ) VALUES (?, ?, ?, ?, ?, ?, ?)
          """,
          partition,
          offset,
          envelope.eventIdBytes(),
          envelope.payloadSha256(),
          envelope.event().getSourceInputOffset(),
          generationId,
          observedAtUnixMs);
    }

    private void advanceProgress(
        int partition, long nextOffset, long observedAtUnixMs, UUID generationId,
        byte[] fingerprint) {
      jdbc.update(
          """
          INSERT INTO market_data_projection.unified_partition_progress (
            partition_id, expected_next_offset, prefix_sha256, generation_id, updated_at_unix_ms
          ) VALUES (?, ?, ?, ?, ?)
          ON CONFLICT (partition_id) DO UPDATE SET
            expected_next_offset = EXCLUDED.expected_next_offset,
            prefix_sha256 = EXCLUDED.prefix_sha256,
            updated_at_unix_ms = EXCLUDED.updated_at_unix_ms
          """,
          partition,
          nextOffset,
          fingerprint,
          generationId,
          observedAtUnixMs);
    }

  }

  private static final class BookState {
    private final JdbcTemplate jdbc;

    private BookState(JdbcTemplate jdbc) {
      this.jdbc = jdbc;
    }

    private Optional<LastTrade> applyMutation(MatchingEvent event, byte[] eventId) {
      return switch (event.getEventType()) {
        case MATCHING_EVENT_TYPE_ORDER_RESTED -> {
          insertRested(event.getOrderRested(), eventId);
          yield Optional.empty();
        }
        case MATCHING_EVENT_TYPE_TRADE_EXECUTED ->
            Optional.of(updateTrade(event.getTradeExecuted(), eventId));
        case MATCHING_EVENT_TYPE_ORDER_CANCELLED -> {
          applyTerminal(event.getOrderCancelled());
          yield Optional.empty();
        }
        case MATCHING_EVENT_TYPE_ORDER_EXPIRED -> {
          applyTerminal(event.getOrderExpired());
          yield Optional.empty();
        }
        case MATCHING_EVENT_TYPE_UNSPECIFIED, UNRECOGNIZED ->
            throw new IllegalArgumentException("Unsupported source event");
      };
    }

    private void insertRested(OrderRested rested, byte[] eventId) {
      jdbc.update(
          """
          INSERT INTO market_data_projection.unified_order_book_entries (
            order_id, venue_mic, symbol, side, price_units, leaves_quantity_shares, last_event_id
          ) VALUES (?, ?, ?, ?, ?, ?, ?)
          """,
          UUID.fromString(rested.getOrderId()),
          rested.getInstrument().getVenueMic(),
          rested.getInstrument().getSymbol(),
          MarketDataSqlValues.sideCode(rested.getSide()),
          rested.getRestingPriceUnits(),
          rested.getLeavesQuantityShares(),
          eventId);
    }

    private LastTrade updateTrade(TradeExecuted trade, byte[] eventId) {
      final var maker = trade.getMaker();
      final long expectedLeaves = Math.addExact(
          maker.getLeavesQuantityShares(), trade.getQuantityShares());
      final List<Long> currentLeaves =
          jdbc.query(
              """
              SELECT leaves_quantity_shares
              FROM market_data_projection.unified_order_book_entries
              WHERE order_id = ? AND venue_mic = ? AND symbol = ? AND side = ?
                AND price_units = ?
              """,
              (row, ignored) -> row.getLong(1),
              UUID.fromString(maker.getOrderId()),
              trade.getInstrument().getVenueMic(),
              trade.getInstrument().getSymbol(),
              MarketDataSqlValues.sideCode(maker.getSide()),
              trade.getPriceUnits());
      if (currentLeaves.size() != 1 || currentLeaves.getFirst() != expectedLeaves) {
        throw new IllegalStateException(
            "The maker order is missing or has an unexpected instrument, side, trade price, "
                + "or pre-trade quantity");
      }
      if (maker.getLeavesQuantityShares() == 0L) {
        jdbc.update(
            "DELETE FROM market_data_projection.unified_order_book_entries WHERE order_id = ?",
            UUID.fromString(maker.getOrderId()));
      } else {
        jdbc.update(
            """
            UPDATE market_data_projection.unified_order_book_entries
            SET leaves_quantity_shares = ?, last_event_id = ?
            WHERE order_id = ?
            """,
            maker.getLeavesQuantityShares(),
            eventId,
            UUID.fromString(maker.getOrderId()));
      }
      return new LastTrade(trade.getPriceUnits(), trade.getQuantityShares());
    }

    private void applyTerminal(OrderTerminal terminal) {
      switch (terminal.getReason()) {
        case CANCELLATION_REASON_IOC_REMAINDER, CANCELLATION_REASON_FOK_NOT_FILLED -> {
          // These taker orders never entered the resting book.
        }
        case CANCELLATION_REASON_USER_REQUEST, CANCELLATION_REASON_SESSION_EXPIRED -> {
          final int removed =
              jdbc.update(
                  """
                  DELETE FROM market_data_projection.unified_order_book_entries
                  WHERE order_id = ? AND venue_mic = ? AND symbol = ? AND side = ?
                    AND leaves_quantity_shares = ?
                  """,
                  UUID.fromString(terminal.getOrderId()),
                  terminal.getInstrument().getVenueMic(),
                  terminal.getInstrument().getSymbol(),
                  MarketDataSqlValues.sideCode(terminal.getSide()),
                  terminal.getLeavesQuantityShares());
          if (removed != 1) {
            throw new IllegalStateException(
                "The Matching Event order, instrument, side, or remaining quantity "
                    + "does not match a stored resting order");
          }
        }
        default -> throw new IllegalArgumentException("Unsupported terminal reason");
      }
    }

    private List<PriceLevel> topFive(MarketDataInstrument instrument, Side side) {
      final String ordering = side == Side.SIDE_BUY ? "DESC" : "ASC";
      return jdbc.query(
          """
          SELECT price_units, SUM(leaves_quantity_shares)
          FROM market_data_projection.unified_order_book_entries
          WHERE venue_mic = ? AND symbol = ? AND side = ?
          GROUP BY price_units
          ORDER BY price_units
          """ + ordering + " LIMIT 5",
          (row, ignored) -> new PriceLevel(row.getLong(1), row.getLong(2)),
          instrument.venueMic(),
          instrument.symbol(),
          MarketDataSqlValues.sideCode(side));
    }

  }

  private static final class SnapshotProjection {
    private final JdbcTemplate jdbc;
    private final BookState book;
    private final MarketDataSnapshotEncoder encoder = new MarketDataSnapshotEncoder();

    private SnapshotProjection(JdbcTemplate jdbc) {
      this.jdbc = jdbc;
      this.book = new BookState(jdbc);
    }

    private MarketDataProjectionResult applyBusinessEvent(
        FinalMatchingEventEnvelope envelope,
        int partition,
        long offset,
        long observedAtUnixMs,
        UUID generationId) {
      final MatchingEvent event = envelope.event();
      final MarketDataInstrument instrument = MarketDataInstrument.from(event);
      final MarketDataSnapshot previous = previousSnapshot(instrument);
      final Optional<LastTrade> lastTrade = book.applyMutation(event, envelope.eventIdBytes());
      final List<PriceLevel> bids = book.topFive(instrument, Side.SIDE_BUY);
      final List<PriceLevel> asks = book.topFive(instrument, Side.SIDE_SELL);
      final Optional<LastTrade> currentTrade =
          lastTrade.isPresent() ? lastTrade : previousTrade(previous);
      if (!isVisibleChange(previous, currentTrade, bids, asks)) {
        return MarketDataProjectionResult.duplicate();
      }
      final long nextSequence = previous == null ? 1L : Math.addExact(
          previous.getInstrumentSequence(), 1L);
      final MarketDataSnapshotView view =
          new MarketDataSnapshotView(
              envelope.eventIdHex(),
              event.getTradingSessionId(),
              instrument.venueMic(),
              instrument.symbol(),
              nextSequence,
              partition,
              offset,
              observedAtUnixMs,
              currentTrade,
              bids,
              asks);
      final MarketDataSnapshot snapshot = encoder.snapshot(view);
      writeLatest(instrument, snapshot, envelope.eventIdBytes(), generationId, observedAtUnixMs);
      return MarketDataProjectionResult.applied(view);
    }

    private MarketDataSnapshot previousSnapshot(MarketDataInstrument instrument) {
      final List<MarketDataSnapshot> existing =
          jdbc.query(
              """
              SELECT snapshot_payload
              FROM market_data_projection.unified_instrument_latest
              WHERE venue_mic = ? AND symbol = ?
              """,
              (row, ignored) -> decodeSnapshot(row.getBytes(1)),
              instrument.venueMic(),
              instrument.symbol());
      return existing.isEmpty() ? null : existing.getFirst();
    }

    private static Optional<LastTrade> previousTrade(MarketDataSnapshot previous) {
      if (previous == null || !previous.getHasLastTrade()) {
        return Optional.empty();
      }
      return Optional.of(
          new LastTrade(previous.getLastTradePriceUnits(), previous.getLastTradeQuantityShares()));
    }

    private static boolean isVisibleChange(
        MarketDataSnapshot previous,
        Optional<LastTrade> lastTrade,
        List<PriceLevel> bids,
        List<PriceLevel> asks) {
      if (previous == null) {
        return lastTrade.isPresent() || !bids.isEmpty() || !asks.isEmpty();
      }
      return !previousTrade(previous).equals(lastTrade)
          || !previous.getBidsList().equals(toProtoLevels(bids))
          || !previous.getAsksList().equals(toProtoLevels(asks));
    }

    private static List<com.simplematch.contracts.marketdata.runtime.v1.PriceLevel> toProtoLevels(
        List<PriceLevel> levels) {
      return levels.stream()
          .map(level -> com.simplematch.contracts.marketdata.runtime.v1.PriceLevel.newBuilder()
              .setPriceUnits(level.priceUnits())
              .setQuantityShares(level.quantityShares())
              .build())
          .toList();
    }

    private void writeLatest(
        MarketDataInstrument instrument,
        MarketDataSnapshot snapshot,
        byte[] sourceEventId,
        UUID generationId,
        long observedAtUnixMs) {
      jdbc.update(
          """
          INSERT INTO market_data_projection.unified_instrument_latest (
            venue_mic, symbol, instrument_sequence, snapshot_payload, source_event_id,
            source_partition_id, source_offset_value, generation_id, updated_at_unix_ms
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
          ON CONFLICT (venue_mic, symbol) DO UPDATE SET
            instrument_sequence = EXCLUDED.instrument_sequence,
            snapshot_payload = EXCLUDED.snapshot_payload,
            source_event_id = EXCLUDED.source_event_id,
            source_partition_id = EXCLUDED.source_partition_id,
            source_offset_value = EXCLUDED.source_offset_value,
            generation_id = EXCLUDED.generation_id,
            updated_at_unix_ms = EXCLUDED.updated_at_unix_ms
          """,
          instrument.venueMic(),
          instrument.symbol(),
          snapshot.getInstrumentSequence(),
          snapshot.toByteArray(),
          sourceEventId,
          snapshot.getSourcePartitionId(),
          snapshot.getSourceKafkaOffset(),
          generationId,
          observedAtUnixMs);
    }

  }

  private record Generation(
      UUID id, String session, LocalDate artifactDay, String artifactHash, String routingVersion) {}

  private record Progress(long expectedNext, ByteString prefixSha256, UUID generationId) {}

  private record ProgressWithActiveGeneration(
      long expectedNext, ByteString prefixSha256, UUID generationId, UUID activeGenerationId) {}

  private record SourceIdentity(ByteString eventId, ByteString hash) {}

  private record InboxProofRow(long offset, ByteString eventId, ByteString payloadSha256,
      long sourceInputOffset, UUID generation, UUID activeGeneration) {
    private void requirePosition(int partition, long expectedOffset, long checkpoint) {
      if (offset != expectedOffset || offset >= checkpoint || activeGeneration == null
          || !generation.equals(activeGeneration)) {
        throw new IllegalStateException(
            "The PostgreSQL source Inbox has an unexpected offset or generation at "
                + partition + "@" + expectedOffset);
      }
    }
  }
}
