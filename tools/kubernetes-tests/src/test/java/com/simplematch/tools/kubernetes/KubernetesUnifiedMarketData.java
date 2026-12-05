package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.simplematch.contracts.marketdata.runtime.v1.MarketDataSnapshot;
import com.simplematch.tools.riskmatchinge2e.MarketDataSnapshotObserver;
import com.simplematch.tools.riskmatchinge2e.MarketDataSnapshotObserver.LastTradeObservation;
import com.simplematch.tools.riskmatchinge2e.MarketDataSnapshotObserver.PriceLevelObservation;
import java.net.InetAddress;
import java.nio.file.Files;
import java.time.Duration;
import java.util.HexFormat;
import java.util.Map;
import java.util.UUID;

/** Observes one real source-backed PostgreSQL latest view through public gRPC bootstrap. */
final class KubernetesUnifiedMarketData {
  private static final Duration OBSERVATION_BUDGET = Duration.ofSeconds(90);
  private final KubernetesBusinessEnvironment.PublicOrder context;

  KubernetesUnifiedMarketData(KubernetesBusinessEnvironment.PublicOrder context) {
    this.context = context;
  }

  void verify(String venueMic, String symbol) throws Exception {
    final var target = context.target();
    final var deployment =
        target.client().read("get", "deployment", "unified-market-data", "-o", "json");
    assertEquals(
        target.run().runId(),
        deployment
            .at("/metadata/labels/" + OwnedNamespace.OWNER_LABEL.replace("/", "~1"))
            .asText());
    assertFalse(deployment.at("/metadata/uid").asText().isBlank());
    assertEquals(1, deployment.at("/spec/replicas").asInt());
    assertEquals(1, deployment.at("/status/readyReplicas").asInt());
    assertEquals("Recreate", deployment.at("/spec/strategy/type").asText());
    final String expectedImage =
        target.replacements().get("simplematch/unified-market-data:local");
    assertFalse(expectedImage == null || expectedImage.isBlank());
    assertEquals(expectedImage, deployment.at("/spec/template/spec/containers/0/image").asText());

    final var evidence =
        Files.createDirectory(target.run().evidence().resolve("unified-market-data"));
    final var latest =
        new KubernetesPostgres(target)
            .await(
                """
                SELECT json_build_object(
                  'generationId', l.generation_id::text,
                  'sequence', l.instrument_sequence,
                  'sourcePartition', l.source_partition_id,
                  'sourceOffset', l.source_offset_value,
                  'sourceEventId', encode(l.source_event_id, 'hex'),
                  'snapshot', encode(l.snapshot_payload, 'hex'),
                  'expectedNext', p.expected_next_offset,
                  'inboxFound', EXISTS (
                    SELECT 1 FROM unified_market_data.unified_source_inbox i
                    WHERE i.partition_id = l.source_partition_id
                      AND i.offset_value = l.source_offset_value
                      AND i.event_id = l.source_event_id
                      AND i.generation_id = l.generation_id)
                )
                FROM unified_market_data.unified_instrument_latest l
                JOIN unified_market_data.unified_partition_progress p
                  ON p.partition_id = l.source_partition_id
                 AND p.generation_id = l.generation_id
                JOIN unified_market_data.unified_generation g
                  ON g.generation_id = l.generation_id
                WHERE l.venue_mic = :'venue_mic' AND l.symbol = :'symbol'
                """,
                Map.of("venue_mic", venueMic, "symbol", symbol),
                value -> value.path("sequence").asLong() > 0,
                OBSERVATION_BUDGET);
    UUID.fromString(latest.path("generationId").asText());
    assertTrue(
        latest.path("inboxFound").asBoolean(),
        "The PostgreSQL inbox must contain the latest Snapshot source Event ID");
    assertTrue(
        latest.path("expectedNext").asLong(-1) > latest.path("sourceOffset").asLong(-1),
        "The PostgreSQL expected-next offset must exceed the latest Snapshot source offset");
    final var committed =
        MarketDataSnapshot.parseFrom(HexFormat.of().parseHex(latest.path("snapshot").asText()));

    try (var client = KubernetesUnifiedTlsCredentials.client(target)) {
      try (var forward = target.client().forward("service/unified-market-data", 50053,
          evidence.resolve("grpc-forward.log"))) {
        for (int connection = 1; connection <= 2; connection++) {
          final var observed =
              MarketDataSnapshotObserver.observeTls(
                  InetAddress.getLoopbackAddress().getHostAddress(),
                  forward.port(),
                  venueMic,
                  symbol,
                  OBSERVATION_BUDGET, client.trustCertificate(),
                  client.certificate(), client.privateKey());
          assertMatches(committed, observed);
        }
      }
    }
    context
        .workloadImages()
        .verifySelected(
            target.client(), target.run(), "unified-market-data", "unified-market-data", 1);
  }

  private static void assertMatches(
      MarketDataSnapshot expected, MarketDataSnapshotObserver.Observation actual) {
    assertTrue(expected.getIsSnapshot(), "The PostgreSQL Snapshot must have isSnapshot=true");
    assertTrue(actual.completeSnapshot(), "The gRPC observer must report completeSnapshot=true");
    assertEquals(expected.getSchemaVersion(), actual.schemaVersion());
    assertEquals(expected.getEventId(), actual.eventId());
    assertEquals(expected.getSourceMatchingEventId(), actual.sourceMatchingEventId());
    assertEquals(expected.getTradingSessionId(), actual.tradingSessionId());
    assertEquals(expected.getVenueMic(), actual.venueMic());
    assertEquals(expected.getSymbol(), actual.symbol());
    assertEquals(expected.getInstrumentSequence(), actual.instrumentSequence());
    assertEquals(expected.getSourcePartitionId(), actual.sourcePartitionId());
    assertEquals(expected.getSourceKafkaOffset(), actual.sourceKafkaOffset());
    assertEquals(expected.getGeneratedAtUnixMs(), actual.generatedAtUnixMs());
    assertTrue(expected.getBidsCount() <= 5 && expected.getAsksCount() <= 5);
    assertEquals(
        expected.getBidsList().stream()
            .map(level ->
                new PriceLevelObservation(level.getPriceUnits(), level.getQuantityShares()))
            .toList(),
        actual.bids());
    assertEquals(
        expected.getAsksList().stream()
            .map(level ->
                new PriceLevelObservation(level.getPriceUnits(), level.getQuantityShares()))
            .toList(),
        actual.asks());
    assertEquals(
        expected.getHasLastTrade()
            ? new LastTradeObservation(
                expected.getLastTradePriceUnits(), expected.getLastTradeQuantityShares())
            : null,
        actual.lastTrade());
  }
}
