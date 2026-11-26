package com.simplematch.marketdataprojection.store;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.simplematch.contracts.marketdata.runtime.v1.MarketDataSnapshot;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.marketdataprojection.runtime.MarketDataSnapshotView;
import java.util.Arrays;
import org.springframework.jdbc.core.JdbcTemplate;

/** Stores replayable public-market-data publication facts independently from projection state. */
final class MarketDataOutboxStore {
  private final JdbcTemplate jdbcTemplate;
  private final String marketDataTopic;

  MarketDataOutboxStore(JdbcTemplate jdbcTemplate, String marketDataTopic) {
    this.jdbcTemplate = jdbcTemplate;
    this.marketDataTopic = marketDataTopic;
  }

  /**
   * Inserts one immutable intent or returns its original bytes and time after verifying replay.
   * The caller owns the projection transaction; identity or content conflicts abort that write.
   */
  Publication retainOrInsert(
      byte[] eventId,
      FinalMatchingEventEnvelope source,
      MarketDataSnapshotView view,
      byte[] payload) {
    final String key = view.venueMic() + ":" + view.symbol();
    final byte[] sourceEventId = source.eventIdBytes();
    final byte[] sourceHash = source.payloadSha256();
    final int inserted =
        jdbcTemplate.update(
            """
            INSERT INTO market_data_projection.market_data_events_outbox (
              event_id, source_matching_event_id, message_key, topic, payload, created_at_unix_ms,
              source_payload_sha256
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (source_matching_event_id) DO NOTHING
            """,
            eventId,
            sourceEventId,
            key,
            marketDataTopic,
            payload,
            view.generatedAtUnixMs(),
            sourceHash);
    if (inserted == 1) {
      return new Publication(ByteString.copyFrom(payload), view.generatedAtUnixMs());
    }
    return jdbcTemplate.queryForObject(
        """
        SELECT event_id, message_key, topic, payload, created_at_unix_ms, source_payload_sha256
        FROM market_data_projection.market_data_events_outbox
        WHERE source_matching_event_id = ?
        """,
        (row, ignored) -> {
          final byte[] retained = row.getBytes("payload");
          final long createdAt = row.getLong("created_at_unix_ms");
          if (!Arrays.equals(eventId, row.getBytes("event_id"))
              || !Arrays.equals(sourceHash, row.getBytes("source_payload_sha256"))
              || !key.equals(row.getString("message_key"))
              || !marketDataTopic.equals(row.getString("topic"))
              || !matchesReplay(retained, payload, createdAt)) {
            throw new IllegalStateException(
                "conflicting market-data publication for source " + view.sourceMatchingEventId());
          }
          return new Publication(ByteString.copyFrom(retained), createdAt);
        },
        sourceEventId);
  }

  /** The exact persisted snapshot, including its original generation time. */
  record Publication(ByteString payload, long generatedAtUnixMs) {}

  /** A replay may observe a different wall-clock time, but all business and source fields agree. */
  private boolean matchesReplay(byte[] retained, byte[] reconstructed, long createdAtUnixMs) {
    try {
      final MarketDataSnapshot original = MarketDataSnapshot.parseFrom(retained);
      final MarketDataSnapshot replay = MarketDataSnapshot.parseFrom(reconstructed);
      return original.getGeneratedAtUnixMs() == createdAtUnixMs
          && original.equals(replay.toBuilder().setGeneratedAtUnixMs(createdAtUnixMs).build());
    } catch (InvalidProtocolBufferException invalid) {
      throw new IllegalStateException("invalid market-data publication payload", invalid);
    }
  }

}
