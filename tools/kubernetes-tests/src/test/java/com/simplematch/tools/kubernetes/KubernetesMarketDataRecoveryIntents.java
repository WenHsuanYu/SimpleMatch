package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.simplematch.contracts.marketdata.runtime.v1.MarketDataSnapshot;
import com.simplematch.tools.kubernetes.KubernetesMarketDataPressureRecovery.Intent;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.Map;
import java.util.TreeMap;

/** Reads every immutable outbox identity and validates the persisted protobuf against its row. */
final class KubernetesMarketDataRecoveryIntents {
  private final KubernetesPostgres postgres;
  private final ObjectMapper json = new ObjectMapper();

  KubernetesMarketDataRecoveryIntents(KubernetesPostgres postgres) {
    this.postgres = postgres;
  }

  Map<String, Intent> snapshot() throws Exception {
    final var rows =
        json.readTree(
            postgres.execute(
                """
                SELECT COALESCE(json_agg(json_build_object('id', encode(event_id, 'hex'),
                  'sourceId', encode(source_matching_event_id, 'hex'), 'sourceHash', encode(source_payload_sha256, 'hex'),
                  'key', message_key, 'payload', encode(payload, 'hex'), 'topic', topic,
                  'created', created_at_unix_ms, 'transaction', xmin::text::bigint) ORDER BY event_id), '[]'::json)::text
                FROM market_data_projection.market_data_events_outbox;
                """,
                Map.of()));
    final var result = new TreeMap<String, Intent>();
    final var sourceIds = new HashSet<String>();
    for (var row : rows) {
      final String id = row.required("id").asText();
      final String source = row.required("sourceId").asText();
      final String key = row.required("key").asText();
      final String payload = row.required("payload").asText();
      final var snapshot = MarketDataSnapshot.parseFrom(HexFormat.of().parseHex(payload));
      assertTrue(
          id.matches("[0-9a-f]{64}")
              && source.matches("[0-9a-f]{64}")
              && row.required("sourceHash").asText().matches("[0-9a-f]{64}"));
      assertEquals(KubernetesMarketDataRecoveryKafka.TOPIC, row.required("topic").asText());
      assertEquals(id, snapshot.getEventId());
      assertEquals(source, snapshot.getSourceMatchingEventId());
      assertEquals(key, snapshot.getVenueMic() + ":" + snapshot.getSymbol());
      assertEquals(row.required("created").asLong(), snapshot.getGeneratedAtUnixMs());
      assertTrue(snapshot.getIsSnapshot() && snapshot.getInstrumentSequence() > 0);
      assertTrue(sourceIds.add(source), "Duplicate committed source");
      final var intent =
          new Intent(
              id,
              source,
              key,
              payload,
              snapshot.getInstrumentSequence(),
              row.required("transaction").asLong(),
              row.required("sourceHash").asText(),
              row.required("created").asLong());
      assertFalse(result.containsKey(id));
      result.put(id, intent);
    }
    return Map.copyOf(result);
  }
}
