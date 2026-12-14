package com.simplematch.persistence.store;

import com.simplematch.contracts.matching.runtime.v1.DeterministicEventConflictException;
import java.util.Arrays;
import java.util.HexFormat;
import org.springframework.jdbc.core.JdbcTemplate;

/** Stores exact final-event identity evidence for Persistence's critical consumer. */
final class MatchingEventInboxStore {
  private static final String CONSUMER_NAME = "persistence-matching-events";
  private final JdbcTemplate jdbcTemplate;

  MatchingEventInboxStore(JdbcTemplate jdbcTemplate) {
    this.jdbcTemplate = jdbcTemplate;
  }

  boolean claim(byte[] eventId, byte[] payloadSha256, long receivedAtUnixMs) {
    final int inserted = jdbcTemplate.update(
        """
        INSERT INTO persistence.matching_event_inbox (
          consumer_name, event_id, payload_sha256, received_at_unix_ms
        ) VALUES (?, ?, ?, ?)
        ON CONFLICT (consumer_name, event_id) DO NOTHING
        """,
        CONSUMER_NAME, eventId, payloadSha256, receivedAtUnixMs);
    if (inserted == 1) {
      return true;
    }
    final byte[] existingHash = jdbcTemplate.queryForObject(
        """
        SELECT payload_sha256
        FROM persistence.matching_event_inbox
        WHERE consumer_name = ? AND event_id = ?
        """,
        byte[].class, CONSUMER_NAME, eventId);
    assertMatchingHash(eventId, existingHash, payloadSha256);
    return false;
  }

  private void assertMatchingHash(byte[] eventId, byte[] existing, byte[] observed) {
    if (!Arrays.equals(existing, observed)) {
      throw new DeterministicEventConflictException(HexFormat.of().formatHex(eventId));
    }
  }
}
