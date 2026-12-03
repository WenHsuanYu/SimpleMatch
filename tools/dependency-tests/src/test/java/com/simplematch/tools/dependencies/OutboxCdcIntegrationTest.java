package com.simplematch.tools.dependencies;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.simplematch.tools.recovery.CdcPublicationVerifier;
import java.time.Duration;
import java.time.Instant;
import java.util.EnumMap;
import java.util.UUID;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.jdbc.core.JdbcTemplate;

/** Retains exact outbox publication, dependency outages and actual crash-induced redelivery. */
class OutboxCdcIntegrationTest {
  @Test
  @Timeout(value = 8, unit = java.util.concurrent.TimeUnit.MINUTES)
  void dedicatedCriticalCdcLoginsCaptureAndReplayOnRealPostgresConnectKafka()
      throws Exception {
    new CriticalCdcPublication().verify();
  }

  @Test
  @Timeout(value = 8, unit = java.util.concurrent.TimeUnit.MINUTES)
  void criticalConnectorStartupRefusesMissingPublicationOrRevokedSelect() throws Exception {
    new CriticalCdcPublication().verifyFailClosedBeforeStartingConnect();
  }

  @Test
  @Timeout(value = 6, unit = java.util.concurrent.TimeUnit.MINUTES)
  void normalMarketDataPublicationPreservesEveryCommittedIntent() throws Exception {
    new MarketDataCdcPublication().verify();
  }

  @Test
  @Timeout(value = 12, unit = java.util.concurrent.TimeUnit.MINUTES)
  void marketDataRecoversValidWalAcrossWorkerAndBrokerFailures() throws Exception {
    new MarketDataCdcRecovery().verify();
  }

  @Test
  @Timeout(value = 10, unit = java.util.concurrent.TimeUnit.MINUTES)
  void marketDataRecoversRetainedIntentsAfterActualSlotLoss() throws Exception {
    new MarketDataCdcRecovery().verifyLostSlot();
  }

  @Test
  @Timeout(value = 10, unit = java.util.concurrent.TimeUnit.MINUTES)
  void marketDataPressurePreservesIndependentCriticalCapture() throws Exception {
    new MarketDataCdcRecovery().verifyResourcePressure();
  }

  @ParameterizedTest(name = "real Risk observer rejects {0} conflict")
  @EnumSource(RiskCdcObserverTransport.ConflictKind.class)
  @Timeout(value = 12, unit = java.util.concurrent.TimeUnit.MINUTES)
  void riskObserverDurablyRecordsBeforeKafkaAckAndReplaysWithoutSkippingConflicts(
      RiskCdcObserverTransport.ConflictKind conflict)
      throws Exception {
    new RiskCdcObserverTransport().verify(conflict);
  }

  @Test
  @Timeout(value = 6, unit = java.util.concurrent.TimeUnit.MINUTES)
  void riskRuntimeAppendOnlyRolePreservesRealDebeziumPublication() throws Exception {
    final var environment = CdcEnvironment.criticalCdc();
    final CdcRunEvidence evidence;
    final KafkaPublication kafka;
    try (environment; var credentials = new CriticalCdcProvisioner()) {
      environment.start(credentials);
      evidence = new CdcRunEvidence(environment);
      evidence.capture(new com.fasterxml.jackson.databind.ObjectMapper().createObjectNode()
          .put("scenario", "risk-runtime-append-only"));
      final var runtime = credentials.runtimeSource(environment.postgres, CdcOwner.RISK);
      assertEquals("risk_service_runtime",
          new JdbcTemplate(runtime).queryForObject("SELECT current_user", String.class));

      kafka = new KafkaPublication(environment.bootstrap());
      try (kafka) {
        kafka.assertTopology(CdcOwner.RISK, 1);
        environment.connect.pause(CdcOwner.RISK);
        final var baseline = kafka.baseline(CdcOwner.RISK);
        final CdcOutbox outbox = new CdcOutbox(runtime);
        final var insertion = outbox.insert(CdcOwner.RISK, "runtime-append-only", 1);
        final UUID event = UUID.fromString(insertion.path("inserted_event_id").asText());
        final var original = outbox.probe(CdcOwner.RISK, "runtime-append-only", null);
        outbox.assertRiskAppendOnlyBeforeObservation(event);
        assertEquals(original, outbox.probe(CdcOwner.RISK, "runtime-append-only", null));
        environment.connect.resume(CdcOwner.RISK);
        kafka.verify(original, baseline);
      }
    }
    evidence.complete(environment, kafka);
  }

  @ParameterizedTest(name = "real outbox recovery with RF{0}")
  @ValueSource(ints = {1, 3})
  @Timeout(value = 12, unit = java.util.concurrent.TimeUnit.MINUTES)
  void exactDurableEventsSurviveConnectorBrokerAndProcessFailures(int replication)
      throws Exception {
    final CdcEnvironment environment = new CdcEnvironment(replication);
    CdcRunEvidence evidence;
    KafkaPublication observations;
    try (environment) {
      environment.start();
      evidence = new CdcRunEvidence(environment);
      final CdcOutbox outbox = new CdcOutbox(environment.database);
      observations = new KafkaPublication(environment.bootstrap());
      try (KafkaPublication kafka = observations) {
        for (CdcOwner owner : CdcOwner.values()) {
          kafka.assertTopology(owner, replication);
          final var before = kafka.baseline(owner);
          outbox.insert(owner, "baseline", 1);
          kafka.verify(outbox.probe(owner, "baseline", null), before);
        }
        final var old = outbox.baseline(CdcOwner.ACCOUNT, "baseline");
        final var transitionOffset = kafka.baseline(CdcOwner.ACCOUNT);
        outbox.insert(CdcOwner.ACCOUNT, "baseline", 2);
        kafka.verify(outbox.probe(CdcOwner.ACCOUNT, "baseline", old), transitionOffset);
        for (CdcOwner owner : CdcOwner.values()) {
          environment.connect.pause(owner);
          final var before = kafka.baseline(owner);
          outbox.insert(owner, "paused", 2);
          final var probe = outbox.probe(owner, "paused", null);
          environment.connect.resume(owner);
          kafka.verify(probe, before);
          CdcPublicationVerifier.sameProbe(probe, outbox.probe(owner, "paused", null));
        }
        final var brokerBaselines = new EnumMap<CdcOwner, JsonNode>(CdcOwner.class);
        final var brokerProbes = new EnumMap<CdcOwner, JsonNode>(CdcOwner.class);
        for (CdcOwner owner : CdcOwner.values()) {
          brokerBaselines.put(owner, kafka.baseline(owner));
        }
        environment.stopBrokers();
        if (replication == 3) {
          // Exercise membership expiry independently of the host's broker shutdown speed.
          Thread.sleep(Duration.ofSeconds(30));
        }
        for (CdcOwner owner : CdcOwner.values()) {
          outbox.insert(owner, "broker-unavailable", 3);
          brokerProbes.put(owner, outbox.probe(owner, "broker-unavailable", null));
        }
        environment.startBrokers();
        for (CdcOwner owner : CdcOwner.values()) {
          kafka.verify(brokerProbes.get(owner), brokerBaselines.get(owner));
          CdcPublicationVerifier.sameProbe(
              brokerProbes.get(owner), outbox.probe(owner, "broker-unavailable", null));
        }
        redelivery(environment, outbox, kafka);
      }
    }
    evidence.complete(environment, observations);
  }

  private void redelivery(CdcEnvironment environment, CdcOutbox outbox, KafkaPublication kafka)
      throws Exception {
    final var checkpoints = new EnumMap<CdcOwner, JsonNode>(CdcOwner.class);
    final Instant deadline = Instant.now().plusSeconds(150);
    boolean complete = false;
    while (Instant.now().isBefore(deadline) && !complete) {
      complete = true;
      for (CdcOwner owner : CdcOwner.values()) {
        final var current = environment.connect.offsets(owner);
        checkpoints.put(owner, current);
        complete &= current.isArray() && !current.isEmpty();
      }
      if (!complete) {
        Thread.sleep(250);
      }
    }
    assertTrue(complete, "Connect did not commit a source checkpoint before crash scenario");
    final var probes = new EnumMap<CdcOwner, JsonNode>(CdcOwner.class);
    for (CdcOwner owner : CdcOwner.values()) {
      final var before = kafka.baseline(owner);
      outbox.insert(owner, "uncommitted", 4);
      final var probe = outbox.probe(owner, "uncommitted", null);
      probes.put(owner, probe);
      kafka.verify(probe, before);
    }
    final var crashBaselines = new EnumMap<CdcOwner, JsonNode>(CdcOwner.class);
    for (CdcOwner owner : CdcOwner.values()) {
      assertEquals(
          checkpoints.get(owner),
          environment.connect.offsets(owner),
          "Source offset committed before the controlled crash");
      crashBaselines.put(owner, kafka.baseline(owner));
    }
    environment.crashWorker();
    for (CdcOwner owner : CdcOwner.values()) {
      kafka.verify(probes.get(owner), crashBaselines.get(owner));
      CdcPublicationVerifier.sameProbe(probes.get(owner), outbox.probe(owner, "uncommitted", null));
    }
  }
}
