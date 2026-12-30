package com.simplematch.marketdata.store;

import com.google.protobuf.InvalidProtocolBufferException;
import com.simplematch.marketdata.store.BookSnapshot.Instrument;
import com.simplematch.marketdata.store.JdbcSourceLedger.Generation;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import javax.sql.DataSource;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;

/** Reads latest PostgreSQL-committed complete snapshots from one consistent SQL statement. */
final class JdbcBookSnapshotStore {
  private final JdbcClient jdbcClient;
  private final int queryTimeoutSeconds;
  private final Generation generation;

  JdbcBookSnapshotStore(DataSource database, Generation generation) {
    this(database, generation, JdbcTransactionDeadline.DEFAULT_QUERY_TIMEOUT);
  }

  JdbcBookSnapshotStore(DataSource database, Generation generation, Duration queryTimeout) {
    this.jdbcClient = JdbcClient.create(database);
    this.queryTimeoutSeconds = JdbcTransactionDeadline.toQueryTimeoutSeconds(queryTimeout);
    this.generation = generation;
  }

  /** Rejects missing, stale or internally inconsistent durable source state. */
  List<BookSnapshot> loadCommitted() {
    try {
      return Objects.requireNonNull(
          jdbcClient
              .sql(
                  """
                  SELECT g.generation_id, i.venue_mic, i.symbol, i.instrument_sequence,
                         i.snapshot_payload, i.source_event_id, i.source_partition_id,
                         i.source_offset_value, i.generation_id, i.updated_at_unix_ms,
                         g.partition_count
                  FROM market_data.market_data_generation g
                  LEFT JOIN market_data.market_data_instrument_latest i ON TRUE
                  WHERE g.singleton=TRUE
                  ORDER BY i.venue_mic, i.symbol
                  """)
              .withQueryTimeout(queryTimeoutSeconds)
              .query(this::readRows));
    } catch (DataAccessException failure) {
      throw new IllegalStateException("Cannot read committed Market Data snapshots", failure);
    }
  }

  /** Merges PG-committed snapshots with truthful pre-trade snapshots for eligible instruments. */
  List<BookSnapshot> loadCommittedWithPreTrade(PublicReferenceCatalog catalog) {
    final List<BookSnapshot> committed = loadCommitted();
    if (catalog == null) {
      return committed;
    }
    final Map<Instrument, BookSnapshot> byInstrument = new LinkedHashMap<>();
    for (var item : catalog.allInstruments()) {
      byInstrument.put(
          item.instrument(), BookSnapshot.preTrade(catalog.tradingSessionId(), item.instrument()));
    }
    for (var snapshot : committed) {
      byInstrument.put(snapshot.instrument(), snapshot);
    }
    return List.copyOf(byInstrument.values());
  }

  /** Reads one PG-committed snapshot for one venue-qualified instrument, if present. */
  Optional<BookSnapshot> findCommitted(Instrument instrument) {
    Objects.requireNonNull(instrument, "instrument");
    try {
      return Objects.requireNonNull(
          jdbcClient
              .sql(
                  """
                  SELECT g.generation_id, i.venue_mic, i.symbol, i.instrument_sequence,
                         i.snapshot_payload, i.source_event_id, i.source_partition_id,
                         i.source_offset_value, i.generation_id, i.updated_at_unix_ms,
                         g.partition_count
                  FROM market_data.market_data_generation g
                  LEFT JOIN market_data.market_data_instrument_latest i
                    ON i.venue_mic = :venueMic AND i.symbol = :symbol
                  WHERE g.singleton = TRUE
                  """)
              .param("venueMic", instrument.venueMic())
              .param("symbol", instrument.symbol())
              .withQueryTimeout(queryTimeoutSeconds)
              .query(this::readSingleRow));
    } catch (DataAccessException failure) {
      throw new IllegalStateException("Cannot read committed Market Data snapshot", failure);
    }
  }

  private Optional<BookSnapshot> readSingleRow(ResultSet rows) throws SQLException {
    if (!rows.next()) {
      throw new IllegalStateException("Verified source generation is missing");
    }
    if (!generation.id().equals(rows.getObject(1, UUID.class))
        || generation.partitionCount() != rows.getInt(11)) {
      throw new IllegalStateException("Committed source generation has changed");
    }
    return rows.getString(2) == null ? Optional.empty() : Optional.of(read(rows));
  }

  private List<BookSnapshot> readRows(ResultSet rows) throws SQLException {
    if (!rows.next()) {
      throw new IllegalStateException("Verified source generation is missing");
    }
    final List<BookSnapshot> snapshots = new ArrayList<>();
    while (true) {
      if (!generation.id().equals(rows.getObject(1, UUID.class))
          || generation.partitionCount() != rows.getInt(11)) {
        throw new IllegalStateException("Committed source generation has changed");
      }
      if (rows.getString(2) != null) {
        snapshots.add(read(rows));
      }
      if (!rows.next()) {
        break;
      }
    }
    return List.copyOf(snapshots);
  }

  private BookSnapshot read(ResultSet rows) throws SQLException {
    final BookSnapshot snapshot;
    try {
      snapshot = ProtobufBookSnapshotCodec.parseBytes(rows.getBytes(5));
    } catch (InvalidProtocolBufferException invalid) {
      throw new IllegalStateException("Durable complete Snapshot protobuf is invalid", invalid);
    }
    requireSnapshotIdentity(rows, snapshot);
    requireSourceProvenance(rows, snapshot);
    return snapshot;
  }

  private void requireSnapshotIdentity(ResultSet rows, BookSnapshot snapshot)
      throws SQLException {
    if (!generation.id().equals(rows.getObject(9, UUID.class))
        || !generation.tradingSessionId().equals(snapshot.tradingSessionId())
        || !rows.getString(2).equals(snapshot.instrument().venueMic())
        || !rows.getString(3).equals(snapshot.instrument().symbol())
        || rows.getLong(4) != snapshot.instrumentSequence()) {
      throw new IllegalStateException("Committed Snapshot generation or identity is inconsistent");
    }
  }

  private void requireSourceProvenance(ResultSet rows, BookSnapshot snapshot)
      throws SQLException {
    if (!HexFormat.of().formatHex(rows.getBytes(6))
            .equals(snapshot.sourceMatchingEventId())
        || rows.getInt(7) < 0 || rows.getInt(7) >= generation.partitionCount()
        || rows.getInt(7) != snapshot.sourcePartitionId()
        || rows.getLong(8) != snapshot.sourceKafkaOffset()
        || rows.getLong(10) != snapshot.generatedAtUnixMs()) {
      throw new IllegalStateException("Committed Snapshot source provenance is inconsistent");
    }
  }
}
