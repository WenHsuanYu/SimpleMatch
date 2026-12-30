package com.simplematch.quickfixgateway.kafka;

import com.simplematch.config.delivery.DeliveryPosition;
import com.simplematch.config.delivery.QuarantineEvidence;
import com.simplematch.config.delivery.QuarantineStore;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventKey;
import java.sql.Types;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import org.springframework.jdbc.core.simple.JdbcClient;

/** Persists exact final-event evidence before the Gateway leaves a critical partition stopped. */
public final class JdbcMatchingEventQuarantineStore implements QuarantineStore {
  private final JdbcClient jdbcClient;

  /** Creates the Gateway-local final-event quarantine adapter. */
  public JdbcMatchingEventQuarantineStore(JdbcClient jdbcClient) {
    this.jdbcClient = Objects.requireNonNull(jdbcClient, "jdbcClient");
  }

  @Override
  public void save(QuarantineEvidence evidence) {
    final DeliveryPosition position = evidence.record().position();
    jdbcClient.sql(
        """
        INSERT INTO quickfix_gateway.matching_consumer_quarantines (
          consumer_name, topic, partition_id, offset_value, event_id, payload_sha256, reason,
          status, quarantined_at_unix_ms
        ) VALUES (
          :consumerName, :topic, :partitionId, :offsetValue, :eventId, :payloadSha256, :reason,
          'QUARANTINED', :quarantinedAtUnixMs
        )
        """)
        .param("consumerName", evidence.consumerName())
        .param("topic", position.topic())
        .param("partitionId", position.partition())
        .param("offsetValue", position.offset())
        .param("eventId", binaryEventId(evidence.record().eventId()).orElse(null), Types.BINARY)
        .param("payloadSha256", FinalMatchingEventEnvelope.sha256(evidence.record().payload()))
        .param("reason", evidence.reason())
        .param("quarantinedAtUnixMs", evidence.quarantinedAt().toEpochMilli())
        .update();
  }

  @Override
  public List<DeliveryPosition> loadOpenPositions(String consumerName) {
    return jdbcClient.sql(
        """
        SELECT topic, partition_id AS partition, offset_value AS "offset"
        FROM quickfix_gateway.matching_consumer_quarantines
        WHERE consumer_name = :consumerName AND status = 'QUARANTINED'
        ORDER BY topic, partition_id, offset_value
        """)
        .param("consumerName", consumerName)
        .query(DeliveryPosition.class)
        .list();
  }

  @Override
  public void markRecovered(String consumerName, DeliveryPosition position,
      long recoveredAtUnixMs) {
    final int updated = jdbcClient.sql(
        """
        UPDATE quickfix_gateway.matching_consumer_quarantines
        SET status = 'RECOVERED', recovered_at_unix_ms = :recoveredAtUnixMs
        WHERE consumer_name = :consumerName AND topic = :topic
          AND partition_id = :partitionId AND offset_value = :offsetValue
          AND status = 'QUARANTINED'
        """)
        .param("recoveredAtUnixMs", recoveredAtUnixMs)
        .param("consumerName", consumerName)
        .param("topic", position.topic())
        .param("partitionId", position.partition())
        .param("offsetValue", position.offset())
        .update();
    if (updated != 1) {
      throw new IllegalStateException(
          "Gateway final-event quarantine recovery found no open record");
    }
  }

  private Optional<byte[]> binaryEventId(String eventId) {
    return MatchingEventKey.isValidHex(eventId)
        ? Optional.of(HexFormat.of().parseHex(eventId))
        : Optional.empty();
  }
}
