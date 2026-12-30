package com.simplematch.accountservice.store;

import com.simplematch.config.delivery.DeliveryPosition;
import com.simplematch.config.delivery.QuarantineEvidence;
import com.simplematch.config.delivery.QuarantineStore;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventKey;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import org.springframework.jdbc.core.JdbcTemplate;

/** Persists Account final-event raw evidence before a critical Kafka partition remains stopped. */
public final class JdbcMatchingEventQuarantineStore implements QuarantineStore {
  private final JdbcTemplate jdbcTemplate;

  /** Creates the Account final-event quarantine adapter. */
  public JdbcMatchingEventQuarantineStore(JdbcTemplate jdbcTemplate) {
    this.jdbcTemplate = jdbcTemplate;
  }

  @Override
  public void save(QuarantineEvidence evidence) {
    final DeliveryPosition position = evidence.record().position();
    jdbcTemplate.update(
        """
        INSERT INTO account_service.matching_event_consumer_quarantines (
          consumer_name, topic, partition_id, offset_value, event_id, payload_sha256, reason, status,
          quarantined_at_unix_ms
        ) VALUES (?, ?, ?, ?, ?, ?, ?, 'QUARANTINED', ?)
        """,
        evidence.consumerName(),
        position.topic(),
        position.partition(),
        position.offset(),
        binaryEventId(evidence.record().eventId()).orElse(null),
        FinalMatchingEventEnvelope.sha256(evidence.record().payload()),
        evidence.reason(),
        evidence.quarantinedAt().toEpochMilli());
  }

  @Override
  public List<DeliveryPosition> loadOpenPositions(String consumerName) {
    return jdbcTemplate.query(
        """
        SELECT topic, partition_id, offset_value
        FROM account_service.matching_event_consumer_quarantines
        WHERE consumer_name = ? AND status = 'QUARANTINED'
        ORDER BY topic, partition_id, offset_value
        """,
        (resultSet, rowNumber) ->
            new DeliveryPosition(
                resultSet.getString("topic"),
                resultSet.getInt("partition_id"),
                resultSet.getLong("offset_value")),
        consumerName);
  }

  @Override
  public void markRecovered(String consumerName, DeliveryPosition position,
      long recoveredAtUnixMs) {
    if (jdbcTemplate.update(
            """
            UPDATE account_service.matching_event_consumer_quarantines
            SET status = 'RECOVERED', recovered_at_unix_ms = ?
            WHERE consumer_name = ? AND topic = ? AND partition_id = ? AND offset_value = ?
              AND status = 'QUARANTINED'
            """,
            recoveredAtUnixMs,
            consumerName,
            position.topic(),
            position.partition(),
            position.offset())
        != 1) {
      throw new IllegalStateException(
          "Account final Matching Event recovery requires exactly one quarantined record.");
    }
  }

  private Optional<byte[]> binaryEventId(String eventId) {
    return MatchingEventKey.isValidHex(eventId)
        ? Optional.of(HexFormat.of().parseHex(eventId))
        : Optional.empty();
  }
}
