package com.simplematch.tools.dependencies;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.simplematch.tools.postgresql.PostgresPrincipals.Principal;
import java.time.Instant;
import java.util.EnumMap;

/** Exercises the actual Debezium pgoutput wire path with preprovisioned, nonowner CDC logins. */
final class CriticalCdcPublication {
  void verify() throws Exception {
    final var environment = CdcEnvironment.criticalCdc();
    final KafkaPublication observations;
    try (environment; var credentials = new CriticalCdcProvisioner()) {
      environment.start(credentials);
      final var configurations = new EnumMap<CdcOwner, JsonNode>(CdcOwner.class);
      for (CdcOwner owner : CdcOwner.values()) {
        final JsonNode configuration = environment.connect.captureConfiguration(owner.connector());
        configurations.put(owner, configuration);
        final String expectedRole = owner == CdcOwner.RISK
            ? Principal.RISK_CDC.role() : Principal.ACCOUNT_CDC.role();
        final String expectedPublication = owner == CdcOwner.RISK
            ? "dbz_risk_service_outbox" : "dbz_account_service_outbox";
        final String expectedSlot = owner == CdcOwner.RISK
            ? "risk_service_outbox" : "account_service_outbox";
        assertEquals(expectedRole, configuration.path("database.user").asText());
        assertEquals("disabled", configuration.path("publication.autocreate.mode").asText());
        assertEquals(expectedPublication, configuration.path("publication.name").asText());
        assertEquals(expectedSlot, configuration.path("slot.name").asText());
        assertEquals(owner.schema() + ".outbox", configuration.path("table.include.list").asText());
      }

      final var outboxes = new EnumMap<CdcOwner, CdcOutbox>(CdcOwner.class);
      observations = new KafkaPublication(environment.bootstrap());
      try (var kafka = observations) {
        for (CdcOwner owner : CdcOwner.values()) {
          final var outbox = new CdcOutbox(credentials.runtimeSource(environment.postgres, owner));
          outboxes.put(owner, outbox);
          kafka.assertTopology(owner, 1);
          final JsonNode before = kafka.baseline(owner);
          outbox.insert(owner, "critical-baseline", 1);
          kafka.verify(outbox.probe(owner, "critical-baseline", null), before);
        }
        final EnumMap<CdcOwner, JsonNode> committed = waitForCommittedOffsets(environment);
        final EnumMap<CdcOwner, JsonNode> replay = new EnumMap<>(CdcOwner.class);
        final EnumMap<CdcOwner, JsonNode> replayBaselines = new EnumMap<>(CdcOwner.class);
        for (CdcOwner owner : CdcOwner.values()) {
          final CdcOutbox outbox = outboxes.get(owner);
          final JsonNode before = kafka.baseline(owner);
          outbox.insert(owner, "critical-replay", 2);
          final JsonNode probe = outbox.probe(owner, "critical-replay", null);
          kafka.verify(probe, before);
          assertEquals(committed.get(owner), environment.connect.offsets(owner),
              "Source checkpoint changed before controlled worker crash");
          replay.put(owner, probe);
          replayBaselines.put(owner, kafka.baseline(owner));
        }
        environment.crashWorker();
        for (CdcOwner owner : CdcOwner.values()) {
          assertEquals(configurations.get(owner),
              environment.connect.captureConfiguration(owner.connector()));
          kafka.verify(replay.get(owner), replayBaselines.get(owner));
        }
      }
    }
  }

  void verifyFailClosedBeforeStartingConnect() throws Exception {
    for (var drift : new CriticalCdcProvisioner.Drift[]{
        CriticalCdcProvisioner.Drift.MISSING_PUBLICATION,
        CriticalCdcProvisioner.Drift.BROAD_PUBLICATION,
        CriticalCdcProvisioner.Drift.REVOKED_SELECT,
        CriticalCdcProvisioner.Drift.CROSS_TABLE_READ,
        CriticalCdcProvisioner.Drift.COLUMN_WRITE,
        CriticalCdcProvisioner.Drift.DATABASE_CREATE,
        CriticalCdcProvisioner.Drift.DEFAULT_FUNCTION_GRANT,
        CriticalCdcProvisioner.Drift.MISSING_SCRAM,
        CriticalCdcProvisioner.Drift.WRONG_PUBLICATION_OWNER,
        CriticalCdcProvisioner.Drift.FUNCTION_EXECUTE}) {
      try (var environment = CdcEnvironment.criticalCdc();
          var credentials = new CriticalCdcProvisioner(drift)) {
        final var failure = assertThrows(IllegalStateException.class,
            () -> environment.start(credentials),
            "Critical connector startup must fail on " + drift);
        assertTrue(failure.getMessage().contains("publication-readiness.sql failed"),
            "Expected the native authorization gate to reject " + drift);
        assertTrue(environment.brokers.stream().noneMatch(broker -> broker.isRunning()));
        assertFalse(environment.worker.isRunning());
      }
    }
  }

  private static EnumMap<CdcOwner, JsonNode> waitForCommittedOffsets(CdcEnvironment environment)
      throws Exception {
    final EnumMap<CdcOwner, JsonNode> checkpoints = new EnumMap<>(CdcOwner.class);
    final Instant deadline = Instant.now().plusSeconds(150);
    while (Instant.now().isBefore(deadline)) {
      boolean allCommitted = true;
      for (CdcOwner owner : CdcOwner.values()) {
        final JsonNode offsets = environment.connect.offsets(owner);
        checkpoints.put(owner, offsets);
        allCommitted &= offsets.isArray() && !offsets.isEmpty();
      }
      if (allCommitted) {
        for (CdcOwner owner : CdcOwner.values()) {
          assertNotNull(checkpoints.get(owner));
        }
        return checkpoints;
      }
      Thread.sleep(250);
    }
    throw new IllegalStateException("Critical CDC connectors never committed their first offsets");
  }
}
