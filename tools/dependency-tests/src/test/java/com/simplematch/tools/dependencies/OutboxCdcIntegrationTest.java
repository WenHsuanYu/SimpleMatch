package com.simplematch.tools.dependencies;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.simplematch.tools.recovery.CdcPublicationVerifier;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.EnumMap;
import java.util.UUID;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.utility.MountableFile;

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

  @Test
  @Timeout(value = 12, unit = java.util.concurrent.TimeUnit.MINUTES)
  void riskObserverDurablyRecordsBeforeKafkaAckAndReplaysWithoutSkippingConflicts()
      throws Exception {
    new RiskCdcObserverTransport().verify();
  }

  @Test
  @Timeout(value = 6, unit = java.util.concurrent.TimeUnit.MINUTES)
  void riskRuntimeAppendOnlyRolePreservesRealDebeziumPublication() throws Exception {
    try (CdcEnvironment environment = new CdcEnvironment(1)) {
      final String password = UUID.randomUUID().toString();
      environment.postgres.withEnv("RISK_RUNTIME_PASSWORD", password);
      environment.start();
      final JdbcTemplate owner = new JdbcTemplate(environment.database);
      final Path provisioner = Path.of(System.getProperty("dependencyRepoRoot"),
          "deploy/k8s/overlays/local/provision-risk-service-runtime-role.sql");
      environment.postgres.copyFileToContainer(MountableFile.forHostPath(provisioner),
          "/tmp/provision-risk-runtime.sql");
      final var provision = environment.postgres.execInContainer("psql", "-X", "-v",
          "ON_ERROR_STOP=1", "-U", environment.postgres.getUsername(), "-d",
          environment.postgres.getDatabaseName(), "-f", "/tmp/provision-risk-runtime.sql");
      assertEquals(0, provision.getExitCode(), "Local psql role bootstrap did not succeed");
      final DriverManagerDataSource runtime = new DriverManagerDataSource(
          environment.postgres.getJdbcUrl(), "risk_service_runtime", password);
      runtime.setSchema("risk_service");
      assertEquals("risk_service_runtime",
          new JdbcTemplate(runtime).queryForObject("SELECT current_user", String.class));

      try (KafkaPublication kafka = new KafkaPublication(environment.bootstrap())) {
        kafka.assertTopology(CdcOwner.RISK, 1);
        environment.connect.pause(CdcOwner.RISK);
        final var baseline = kafka.baseline(CdcOwner.RISK);
        final CdcOutbox outbox = new CdcOutbox(runtime);
        final var insertion = outbox.insert(CdcOwner.RISK, "runtime-append-only", 1);
        final UUID event = UUID.fromString(insertion.path("inserted_event_id").asText());
        final var original = outbox.probe(CdcOwner.RISK, "runtime-append-only", null);
        assertEquals(0L, owner.queryForObject(
            "SELECT count(*) FROM risk_service.cdc_delivery_observation WHERE event_id = ?",
            Long.class, event));

        try (var connection = runtime.getConnection()) {
          for (String sql : java.util.List.of(
              "UPDATE risk_service.outbox SET payload = decode('ff', 'hex') WHERE event_id = ?",
              "DELETE FROM risk_service.outbox WHERE event_id = ?")) {
            try (var mutation = connection.prepareStatement(sql)) {
              mutation.setObject(1, event);
              assertEquals("42501", assertThrows(SQLException.class,
                  mutation::executeUpdate).getSQLState());
            }
          }
          try (var mutation = connection.createStatement()) {
            assertEquals("42501", assertThrows(SQLException.class,
                () -> mutation.execute("TRUNCATE risk_service.outbox CASCADE")).getSQLState());
          }
        }
        assertEquals(original, outbox.probe(CdcOwner.RISK, "runtime-append-only", null));
        environment.connect.resume(CdcOwner.RISK);
        kafka.verify(original, baseline);
      }
    }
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
