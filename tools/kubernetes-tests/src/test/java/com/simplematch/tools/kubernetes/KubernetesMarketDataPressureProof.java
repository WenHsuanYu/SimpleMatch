package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Reads and validates the exact PostgreSQL effects of the Market Data pressure phases. */
final class KubernetesMarketDataPressureProof {
  static final String OLD_SLOT = "market_data_projection_outbox";
  static final String NEW_SLOT = OLD_SLOT + "_recovery";
  private static final Duration OBSERVATION = Duration.ofMinutes(2);
  private final KubernetesPostgres postgres;

  KubernetesMarketDataPressureProof(KubernetesPostgres postgres) {
    this.postgres = postgres;
  }

  record Source(String eventId, String payloadHash) {
    Source {
      assertFalse(eventId.isEmpty(), "Missing Matching Kafka event ID");
      assertTrue(eventId.matches("[0-9a-f]{64}"), "Matching Kafka event ID is invalid");
      assertFalse(payloadHash.isEmpty(), "Missing Matching Kafka payload hash");
      assertTrue(payloadHash.matches("[0-9a-f]{64}"), "Matching Kafka payload hash is invalid");
    }
  }

  static void requireSourceHash(Source source, String persistedHash) {
    assertEquals(source.payloadHash(), persistedHash,
        "Outbox source hash differs from the independent Matching Kafka event");
  }

  void awaitCriticalPast(String pinnedSegment) throws Exception {
    postgres.await(
        """
        SELECT (count(*) = 2)::text FROM pg_replication_slots
        WHERE slot_name IN ('risk_service_outbox', 'account_service_outbox')
          AND active AND restart_lsn IS NOT NULL
          AND pg_walfile_name(restart_lsn) > :'segment';
        """,
        Map.of("segment", pinnedSegment),
        JsonNode::asBoolean,
        OBSERVATION);
  }

  void awaitProjection(Source source) throws Exception {
    final var observation = postgres.await(
        """
        SELECT json_build_object('count', count(*),
          'sourceHash', max(encode(source_payload_sha256, 'hex')))::text
        FROM market_data_projection.market_data_events_outbox
        WHERE source_matching_event_id = decode(:'event', 'hex');
        """,
        Map.of("event", source.eventId()),
        value -> value.path("count").asLong(-1) == 1,
        OBSERVATION);
    requireSourceHash(source, observation.path("sourceHash").asText());
  }

  void assertProjectionAbsent(String event) throws Exception {
    assertEquals(
        "0",
        postgres
            .execute(
                """
                SELECT count(*) FROM market_data_projection.market_data_events_outbox
                WHERE source_matching_event_id = decode(:'event', 'hex');
                """,
                Map.of("event", event))
            .strip(),
        "Fenced projection wrote a new IOC intent");
  }

  /** Requires new committed work and growing retention at a fixed stopped checkpoint. */
  static void requireInterrupted(
      KubernetesMarketDataPressureResources.Sample before,
      KubernetesMarketDataPressureResources.Sample after) {
    requireStoppedSlot(before, after);
    assertTrue(after.outboxRows() > before.outboxRows(), "No new committed projection intent");
  }

  static void requireStoppedSlot(
      KubernetesMarketDataPressureResources.Sample before,
      KubernetesMarketDataPressureResources.Sample after) {
    assertTrue(
        hasSlot(before, OLD_SLOT) && hasSlot(after, OLD_SLOT),
        "Stopped slot disappeared before controlled retirement");
    final var prior = before.slot(OLD_SLOT);
    final var current = after.slot(OLD_SLOT);
    for (var slot : List.of(prior, current)) {
      assertFalse(slot.active());
      assertNotNull(slot.restartLsn());
      assertNotNull(slot.confirmedFlushLsn());
      assertNotNull(slot.restartLagBytes());
      assertNotNull(slot.confirmedLagBytes());
      assertTrue(Set.of("reserved", "extended").contains(slot.walStatus()));
      assertEquals(null, slot.invalidationReason());
    }
    assertEquals(prior.restartLsn(), current.restartLsn());
    assertEquals(prior.confirmedFlushLsn(), current.confirmedFlushLsn());
    assertTrue(
        current.restartLagBytes() > prior.restartLagBytes(), "Stopped slot must retain new WAL");
    assertTrue(
        current.confirmedLagBytes() > prior.confirmedLagBytes(),
        "Stopped capture must lag new WAL");
  }

  /** Requires genuine critical WAL, without projection intents or retired-slot recreation. */
  static void requireProtected(
      KubernetesMarketDataPressureResources.Sample before,
      KubernetesMarketDataPressureResources.Sample after) {
    assertFalse(hasSlot(before, OLD_SLOT));
    assertFalse(hasSlot(after, OLD_SLOT));
    assertFalse(hasSlot(before, NEW_SLOT));
    assertFalse(hasSlot(after, NEW_SLOT));
    assertEquals(before.outboxRows(), after.outboxRows());
    assertTrue(after.storage().outboxBytes() <= before.storage().outboxBytes());
    assertTrue(
        after.storage().walPositionBytes() > before.storage().walPositionBytes(),
        "Protected interval must include genuine critical writer WAL");
  }

  static boolean hasSlot(KubernetesMarketDataPressureResources.Sample sample, String name) {
    return sample.slots().stream().anyMatch(slot -> name.equals(slot.name()));
  }
}
