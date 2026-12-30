package com.simplematch.tradeledger.kafka;

import com.simplematch.config.delivery.DeliveryPosition;
import com.simplematch.config.delivery.QuarantineEvidence;
import com.simplematch.config.delivery.QuarantineStore;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventKey;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;

/** Persists exact raw-byte evidence before a critical Trade Ledger partition remains paused. */
public final class JdbcMatchingEventQuarantineStore implements QuarantineStore {
  private final JdbcClient jdbcClient;

  /** Creates the Trade Ledger schema quarantine adapter. */
  public JdbcMatchingEventQuarantineStore(JdbcTemplate jdbcTemplate) {
    this.jdbcClient = JdbcClient.create(jdbcTemplate);
  }

  @Override
  public void save(QuarantineEvidence evidence) {
    final DeliveryPosition position = evidence.record().position();
    jdbcClient
        .sql(
            """
            INSERT INTO persistence.matching_consumer_quarantines (
              consumer_name, topic, partition_id, offset_value, event_id, payload_sha256,
              reason, status, quarantined_at_unix_ms
            ) VALUES (:consumerName, :topic, :partitionId, :offsetValue, :eventId, :payloadSha256,
              :reason, 'QUARANTINED', :quarantinedAt)
            """)
        .param("consumerName", evidence.consumerName())
        .param("topic", position.topic())
        .param("partitionId", position.partition())
        .param("offsetValue", position.offset())
        .param("eventId", binaryEventId(evidence.record().eventId()).orElse(null))
        .param("payloadSha256", FinalMatchingEventEnvelope.sha256(evidence.record().payload()))
        .param("reason", evidence.reason())
        .param("quarantinedAt", evidence.quarantinedAt().toEpochMilli())
        .update();
  }

  @Override
  public List<DeliveryPosition> loadOpenPositions(String consumerName) {
    return jdbcClient
        .sql(
            """
            SELECT topic, partition_id, offset_value
            FROM persistence.matching_consumer_quarantines
            WHERE consumer_name = :consumerName AND status = 'QUARANTINED'
            ORDER BY topic, partition_id, offset_value
            """)
        .param("consumerName", consumerName)
        .query(
            (resultSet, rowNumber) ->
                new DeliveryPosition(
                    resultSet.getString("topic"),
                    resultSet.getInt("partition_id"),
                    resultSet.getLong("offset_value")))
        .list();
  }

  @Override
  public void markRecovered(String consumerName, DeliveryPosition position,
      long recoveredAtUnixMs) {
    final int updated =
        jdbcClient
            .sql(
                """
                UPDATE persistence.matching_consumer_quarantines
                SET status = 'RECOVERED', recovered_at_unix_ms = :recoveredAt
                WHERE consumer_name = :consumerName AND topic = :topic
                  AND partition_id = :partitionId AND offset_value = :offsetValue
                  AND status = 'QUARANTINED'
                """)
            .param("recoveredAt", recoveredAtUnixMs)
            .param("consumerName", consumerName)
            .param("topic", position.topic())
            .param("partitionId", position.partition())
            .param("offsetValue", position.offset())
            .update();
    if (updated != 1) {
      throw new IllegalStateException(
          "Trade Ledger quarantine recovery did not update exactly one open record");
    }
  }

  private Optional<byte[]> binaryEventId(String eventId) {
    return MatchingEventKey.isValidHex(eventId)
        ? Optional.of(HexFormat.of().parseHex(eventId))
        : Optional.empty();
  }
}
