package com.simplematch.marketdatastreamer.stream;

import com.google.protobuf.InvalidProtocolBufferException;
import com.simplematch.contracts.marketdata.runtime.v1.MarketDataSnapshot;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import org.springframework.jdbc.core.JdbcOperations;

/** Stores the latest accepted complete snapshot in the Streamer's owner schema. */
final class JdbcMarketDataSnapshotStore {
  private final JdbcOperations jdbc;

  /** Creates the repository over the service-owned JDBC adapter. */
  JdbcMarketDataSnapshotStore(JdbcOperations jdbc) {
    this.jdbc = jdbc;
  }

  /** Records an immutable identity fingerprint or verifies the previously recorded one. */
  boolean rememberIdentity(String eventId, byte[] fingerprint) {
    final byte[] identity = HexFormat.of().parseHex(eventId);
    if (jdbc.update(
            """
            INSERT INTO marketdata_streamer.snapshot_identity_fingerprint (event_id, business_sha256)
            VALUES (?, ?)
            ON CONFLICT (event_id) DO NOTHING
            """,
            identity,
            fingerprint)
        == 1) {
      return true;
    }
    final byte[] retained = jdbc.queryForObject(
        """
        SELECT business_sha256 FROM marketdata_streamer.snapshot_identity_fingerprint
        WHERE event_id = ?
        """,
        byte[].class, identity);
    if (retained == null) {
      throw new IllegalStateException(
          "PostgreSQL returned no identity fingerprint for the existing Market Data Event ID");
    }
    return Arrays.equals(retained, fingerprint);
  }

  boolean insert(MarketDataSnapshot snapshot, byte[] payload) {
    return jdbc.update(
            """
            INSERT INTO marketdata_streamer.accepted_market_data_snapshot
                (venue_mic, symbol, instrument_sequence, snapshot_payload)
            VALUES (?, ?, ?, ?)
            ON CONFLICT (venue_mic, symbol) DO NOTHING
            """,
            snapshot.getVenueMic(),
            snapshot.getSymbol(),
            snapshot.getInstrumentSequence(),
            payload)
        == 1;
  }

  /** Reads one committed latest snapshot per instrument in a single SQL statement. */
  List<MarketDataSnapshot> loadLatest() {
    return jdbc.query(
        """
        SELECT venue_mic, symbol, instrument_sequence, snapshot_payload
        FROM marketdata_streamer.accepted_market_data_snapshot
        ORDER BY venue_mic, symbol
        """,
        (row, rowNumber) -> readSnapshot(row));
  }

  /** Locks the current accepted instrument state until the owning transaction completes. */
  MarketDataSnapshot lock(MarketDataSnapshot incoming) {
    final MarketDataSnapshot current =
        jdbc.queryForObject(
            """
            SELECT venue_mic, symbol, instrument_sequence, snapshot_payload
            FROM marketdata_streamer.accepted_market_data_snapshot
            WHERE venue_mic = ? AND symbol = ?
            FOR UPDATE
            """,
            (row, rowNumber) -> readSnapshot(row),
            incoming.getVenueMic(),
            incoming.getSymbol());
    if (current == null) {
      throw new IllegalStateException(
          "PostgreSQL returned no Snapshot for the selected instrument");
    }
    return current;
  }

  /** Validates the durable row identity and sequence against its complete payload. */
  private static MarketDataSnapshot readSnapshot(ResultSet row) throws SQLException {
    try {
      final MarketDataSnapshot snapshot = MarketDataSnapshot.parseFrom(row.getBytes(4));
      if (snapshot.getInstrumentSequence() != row.getLong(3)
          || !snapshot.getVenueMic().equals(row.getString(1))
          || !snapshot.getSymbol().equals(row.getString(2))) {
        throw new IllegalStateException(
            "The stored Snapshot instrument or sequence differs from the PostgreSQL row");
      }
      return snapshot;
    } catch (InvalidProtocolBufferException invalid) {
      throw new IllegalStateException(
          "PostgreSQL contains an invalid Market Data Snapshot protobuf", invalid);
    }
  }

  void replace(MarketDataSnapshot snapshot, byte[] payload) {
    final int updated =
        jdbc.update(
            """
            UPDATE marketdata_streamer.accepted_market_data_snapshot
            SET instrument_sequence = ?, snapshot_payload = ?
            WHERE venue_mic = ? AND symbol = ? AND instrument_sequence < ?
            """,
            snapshot.getInstrumentSequence(),
            payload,
            snapshot.getVenueMic(),
            snapshot.getSymbol(),
            snapshot.getInstrumentSequence());
    if (updated != 1) {
      throw new IllegalStateException(
          "PostgreSQL did not update the locked Market Data Snapshot row");
    }
  }
}
