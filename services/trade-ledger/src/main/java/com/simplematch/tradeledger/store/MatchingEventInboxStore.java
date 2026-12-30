package com.simplematch.tradeledger.store;

import com.simplematch.contracts.matching.runtime.v1.DeterministicEventConflictException;
import java.util.Arrays;
import java.util.HexFormat;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;

/** Stores exact final-event identity evidence for Trade Ledger's critical consumer. */
final class MatchingEventInboxStore {
  private static final String CONSUMER_NAME = "persistence-matching-events";
  private final JdbcClient jdbcClient;

  MatchingEventInboxStore(JdbcTemplate jdbcTemplate) {
    this.jdbcClient = JdbcClient.create(jdbcTemplate);
  }

  boolean claim(byte[] eventId, byte[] payloadSha256, long receivedAtUnixMs) {
    final int inserted = jdbcClient
        .sql(
            """
            INSERT INTO persistence.matching_event_inbox (
              consumer_name, event_id, payload_sha256, received_at_unix_ms
            ) VALUES (:consumerName, :eventId, :payloadSha256, :receivedAt)
            ON CONFLICT (consumer_name, event_id) DO NOTHING
            """)
        .param("consumerName", CONSUMER_NAME)
        .param("eventId", eventId)
        .param("payloadSha256", payloadSha256)
        .param("receivedAt", receivedAtUnixMs)
        .update();
    if (inserted == 1) {
      return true;
    }
    final byte[] existingHash = jdbcClient
        .sql(
            """
            SELECT payload_sha256
            FROM persistence.matching_event_inbox
            WHERE consumer_name = :consumerName AND event_id = :eventId
            """)
        .param("consumerName", CONSUMER_NAME)
        .param("eventId", eventId)
        .query(byte[].class)
        .single();
    assertMatchingHash(eventId, existingHash, payloadSha256);
    return false;
  }

  private void assertMatchingHash(byte[] eventId, byte[] existing, byte[] observed) {
    if (!Arrays.equals(existing, observed)) {
      throw new DeterministicEventConflictException(HexFormat.of().formatHex(eventId));
    }
  }
}
