package com.simplematch.unifiedmarketdata.store;

import com.google.protobuf.InvalidProtocolBufferException;
import com.simplematch.contracts.marketdata.runtime.v1.MarketDataSnapshot;
import com.simplematch.unifiedmarketdata.store.JdbcUnifiedSourceLedger.Generation;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import javax.sql.DataSource;

/** Reads latest PostgreSQL-committed complete snapshots from one consistent SQL statement. */
final class UnifiedCommittedSnapshots {
  private static final int QUERY_TIMEOUT_SECONDS = 2;
  private final DataSource database;
  private final Generation generation;

  UnifiedCommittedSnapshots(DataSource database, Generation generation) {
    this.database = Objects.requireNonNull(database, "database");
    this.generation = Objects.requireNonNull(generation, "generation");
  }

  /** Rejects missing, stale or internally inconsistent durable source state. */
  List<MarketDataSnapshot> load() {
    try (var connection = database.getConnection();
        var query = connection.prepareStatement(
            """
            SELECT g.generation_id, i.venue_mic, i.symbol, i.instrument_sequence,
                   i.snapshot_payload, i.source_event_id, i.source_partition_id,
                   i.source_offset_value, i.generation_id, i.updated_at_unix_ms
            FROM unified_market_data.unified_generation g
            LEFT JOIN unified_market_data.unified_instrument_latest i ON TRUE
            WHERE g.singleton=TRUE
            ORDER BY i.venue_mic, i.symbol
            """)) {
      query.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
      try (var rows = query.executeQuery()) {
        return readRows(rows);
      }
    } catch (SQLException failure) {
      throw new IllegalStateException("Cannot read committed Market Data snapshots", failure);
    }
  }

  private List<MarketDataSnapshot> readRows(ResultSet rows) throws SQLException {
    if (!rows.next()) {
      throw new IllegalStateException("Verified source generation is missing");
    }
    final List<MarketDataSnapshot> snapshots = new ArrayList<>();
    while (true) {
      if (!generation.id().equals(rows.getObject(1, UUID.class))) {
        throw new IllegalStateException("Committed source generation has changed");
      }
      if (rows.getString(2) != null) {
        snapshots.add(readSnapshot(rows));
      }
      if (!rows.next()) {
        break;
      }
    }
    return List.copyOf(snapshots);
  }

  private MarketDataSnapshot readSnapshot(ResultSet rows) throws SQLException {
    final MarketDataSnapshot snapshot;
    try {
      snapshot = MarketDataSnapshot.parseFrom(rows.getBytes(5));
    } catch (InvalidProtocolBufferException invalid) {
      throw new IllegalStateException("Durable complete Snapshot protobuf is invalid", invalid);
    }
    requireSnapshotIdentity(rows, snapshot);
    requireSourceProvenance(rows, snapshot);
    return snapshot;
  }

  private void requireSnapshotIdentity(ResultSet rows, MarketDataSnapshot snapshot)
      throws SQLException {
    if (!generation.id().equals(rows.getObject(9, UUID.class))
        || snapshot.getSchemaVersion() != 1 || !snapshot.getIsSnapshot()
        || !generation.tradingSessionId().equals(snapshot.getTradingSessionId())
        || !rows.getString(2).equals(snapshot.getVenueMic())
        || !rows.getString(3).equals(snapshot.getSymbol())
        || rows.getLong(4) != snapshot.getInstrumentSequence()) {
      throw new IllegalStateException("Committed Snapshot generation or identity is inconsistent");
    }
  }

  private static void requireSourceProvenance(ResultSet rows, MarketDataSnapshot snapshot)
      throws SQLException {
    if (!HexFormat.of().formatHex(rows.getBytes(6))
            .equals(snapshot.getSourceMatchingEventId())
        || rows.getInt(7) != snapshot.getSourcePartitionId()
        || rows.getLong(8) != snapshot.getSourceKafkaOffset()
        || rows.getLong(10) != snapshot.getGeneratedAtUnixMs()) {
      throw new IllegalStateException("Committed Snapshot source provenance is inconsistent");
    }
  }
}
