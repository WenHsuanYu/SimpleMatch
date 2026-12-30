package com.simplematch.quickfixgateway.store;

import com.simplematch.contracts.matching.runtime.v1.DeterministicEventConflictException;
import com.simplematch.quickfixgateway.matching.FinalMatchingEventDelivery;
import java.util.Arrays;
import java.util.HexFormat;
import org.springframework.jdbc.core.simple.JdbcClient;

/** SQL operations for Gateway exact-byte inbox evidence during critical final-event consumption. */
final class JdbcDeliveryInboxStore {
  private static final String CONSUMER_NAME = "quickfix-final-matching-events";

  private JdbcDeliveryInboxStore() {}

  static boolean claim(
      JdbcClient jdbcClient, FinalMatchingEventDelivery delivery, long receivedAtUnixMs) {
    final byte[] eventId = delivery.eventIdBytes();
    final byte[] payloadSha256 = delivery.payloadSha256();
    final int inserted = jdbcClient.sql(
        """
        INSERT INTO quickfix_gateway.matching_event_inbox (
          consumer_name, event_id, payload_sha256, raw_payload, received_at_unix_ms
        ) VALUES (:consumerName, :eventId, :payloadSha256, :rawPayload, :receivedAtUnixMs)
        ON CONFLICT (consumer_name, event_id) DO NOTHING
        """)
        .param("consumerName", CONSUMER_NAME)
        .param("eventId", eventId)
        .param("payloadSha256", payloadSha256)
        .param("rawPayload", delivery.rawPayload())
        .param("receivedAtUnixMs", receivedAtUnixMs)
        .update();
    if (inserted == 1) {
      return true;
    }
    final byte[] existingHash = jdbcClient.sql(
        """
        SELECT payload_sha256
        FROM quickfix_gateway.matching_event_inbox
        WHERE consumer_name = :consumerName AND event_id = :eventId
        """)
        .param("consumerName", CONSUMER_NAME)
        .param("eventId", eventId)
        .query(byte[].class)
        .single();
    assertMatchingHash(eventId, existingHash, payloadSha256);
    return false;
  }

  private static void assertMatchingHash(byte[] eventId, byte[] existing, byte[] observed) {
    if (!Arrays.equals(existing, observed)) {
      throw new DeterministicEventConflictException(HexFormat.of().formatHex(eventId));
    }
  }
}
