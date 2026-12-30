package com.simplematch.tools.dependencies;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.simplematch.tools.postgresql.PostgresPrincipals.Principal;
import com.simplematch.tools.recovery.CdcPublicationVerifier;
import java.time.Duration;
import java.time.Instant;
import java.util.EnumMap;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import tools.jackson.databind.JsonNode;

/** Exercises real RF3 Debezium pgoutput publication, outages and crash redelivery. */
final class CriticalCdcPublication {
  private static final int REPLICATION_FACTOR = 3;

  void verify() throws Exception {
    final var environment = new CdcEnvironment(REPLICATION_FACTOR);
    final KafkaPublication observations;
    try (environment; var credentials = new CriticalCdcProvisioner()) {
      environment.start(credentials);
      final var configurations = captureAndAssertConfigurations(environment);
      final var outboxes = new EnumMap<CdcOwner, CdcOutbox>(CdcOwner.class);
      observations = new KafkaPublication(environment.bootstrap());
      try (var kafka = observations) {
        verifyBaselineAndPauseResume(environment, credentials, outboxes, kafka);
        verifyBrokerOutageRecovery(environment, outboxes, kafka);
        verifyWorkerCrashRedelivery(environment, configurations, outboxes, kafka);
      }
    }
  }

  void verifyFailClosedBeforeStartingConnect(CriticalCdcProvisioner.Drift drift) throws Exception {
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

  private static EnumMap<CdcOwner, JsonNode> captureAndAssertConfigurations(
      CdcEnvironment environment) throws Exception {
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
      assertEquals(expectedRole, configuration.path("database.user").asString());
      assertEquals("disabled", configuration.path("publication.autocreate.mode").asString());
      assertEquals(expectedPublication, configuration.path("publication.name").asString());
      assertEquals(expectedSlot, configuration.path("slot.name").asString());
      assertEquals(owner.schema() + ".outbox", configuration.path("table.include.list").asString());
    }
    return configurations;
  }

  private static void verifyBaselineAndPauseResume(
      CdcEnvironment environment,
      CriticalCdcProvisioner credentials,
      EnumMap<CdcOwner, CdcOutbox> outboxes,
      KafkaPublication kafka) throws Exception {
    for (CdcOwner owner : CdcOwner.values()) {
      final var runtime = credentials.runtimeSource(environment.postgres, owner);
      final var outbox = new CdcOutbox(runtime);
      outboxes.put(owner, outbox);
      kafka.assertTopology(owner, REPLICATION_FACTOR);
      if (owner == CdcOwner.RISK) {
        assertEquals("risk_service_runtime",
            new JdbcTemplate(runtime).queryForObject("SELECT current_user", String.class));
        environment.connect.pause(CdcOwner.RISK);
        final JsonNode before = kafka.baseline(CdcOwner.RISK);
        final var insertion = outbox.insert(CdcOwner.RISK, "critical-baseline", 1);
        final UUID event = UUID.fromString(insertion.path("inserted_event_id").asString());
        final JsonNode original = outbox.probe(CdcOwner.RISK, "critical-baseline", null);
        outbox.assertRiskAppendOnlyBeforeObservation(event);
        assertEquals(original, outbox.probe(CdcOwner.RISK, "critical-baseline", null));
        environment.connect.resume(CdcOwner.RISK);
        kafka.verify(original, before);
        CdcPublicationVerifier.sameProbe(
            original, outbox.probe(CdcOwner.RISK, "critical-baseline", null));
      } else {
        final JsonNode before = kafka.baseline(owner);
        outbox.insert(owner, "critical-baseline", 1);
        kafka.verify(outbox.probe(owner, "critical-baseline", null), before);
        final var old = outbox.baseline(owner, "critical-baseline");
        final var transitionOffset = kafka.baseline(owner);
        outbox.insert(owner, "critical-baseline", 2);
        kafka.verify(outbox.probe(owner, "critical-baseline", old), transitionOffset);

        environment.connect.pause(owner);
        final var pausedBefore = kafka.baseline(owner);
        outbox.insert(owner, "paused", 2);
        final var pausedProbe = outbox.probe(owner, "paused", null);
        environment.connect.resume(owner);
        kafka.verify(pausedProbe, pausedBefore);
        CdcPublicationVerifier.sameProbe(pausedProbe, outbox.probe(owner, "paused", null));
      }
    }
  }

  private static void verifyBrokerOutageRecovery(
      CdcEnvironment environment,
      EnumMap<CdcOwner, CdcOutbox> outboxes,
      KafkaPublication kafka) throws Exception {
    final var brokerBaselines = new EnumMap<CdcOwner, JsonNode>(CdcOwner.class);
    final var brokerProbes = new EnumMap<CdcOwner, JsonNode>(CdcOwner.class);
    for (CdcOwner owner : CdcOwner.values()) {
      brokerBaselines.put(owner, kafka.baseline(owner));
    }
    environment.stopBrokers();
    // Exceed CONNECT_SESSION_TIMEOUT_MS (6s) to exercise membership expiry during broker outage.
    Thread.sleep(Duration.ofSeconds(8));
    for (CdcOwner owner : CdcOwner.values()) {
      final CdcOutbox outbox = outboxes.get(owner);
      outbox.insert(owner, "broker-unavailable", 3);
      brokerProbes.put(owner, outbox.probe(owner, "broker-unavailable", null));
    }
    environment.startBrokers();
    for (CdcOwner owner : CdcOwner.values()) {
      kafka.verify(brokerProbes.get(owner), brokerBaselines.get(owner));
      CdcPublicationVerifier.sameProbe(
          brokerProbes.get(owner), outboxes.get(owner).probe(owner, "broker-unavailable", null));
    }
  }

  private static void verifyWorkerCrashRedelivery(
      CdcEnvironment environment,
      EnumMap<CdcOwner, JsonNode> configurations,
      EnumMap<CdcOwner, CdcOutbox> outboxes,
      KafkaPublication kafka) throws Exception {
    final EnumMap<CdcOwner, JsonNode> committed = waitForCommittedOffsets(environment);
    final EnumMap<CdcOwner, JsonNode> replay = new EnumMap<>(CdcOwner.class);
    final EnumMap<CdcOwner, JsonNode> replayBaselines = new EnumMap<>(CdcOwner.class);
    for (CdcOwner owner : CdcOwner.values()) {
      final CdcOutbox outbox = outboxes.get(owner);
      final JsonNode before = kafka.baseline(owner);
      outbox.insert(owner, "critical-replay", 4);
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
      CdcPublicationVerifier.sameProbe(
          replay.get(owner), outboxes.get(owner).probe(owner, "critical-replay", null));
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
