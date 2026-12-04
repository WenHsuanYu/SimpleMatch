package com.simplematch.tools.dependencies;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/** Verifies the JVM options passed to the CDC fixture's container launchers. */
final class CdcEnvironmentKafkaOptionsTest {
  private static final String SUMMARY = "-XX:NativeMemoryTracking=summary";
  private static final String OTHER_OPTIONS = "-Dfixture.first=one -Dfixture.second=two";

  @Test
  void suppliesSummaryTrackingToBrokerAndConnectLaunchers() throws Exception {
    try (var environment = new CdcEnvironment(1)) {
      for (var broker : environment.brokers) {
        assertTrue(broker.getEnvMap().getOrDefault("KAFKA_OPTS", "").endsWith(SUMMARY),
            "Kafka broker launch requires NMT summary");
      }
      for (var worker : environment.allWorkers()) {
        assertTrue(worker.getEnvMap().getOrDefault("KAFKA_OPTS", "").endsWith(SUMMARY),
            "Connect worker launch requires NMT summary");
      }
    }
  }

  @ParameterizedTest
  @MethodSource("inheritedOptions")
  void configuresEachContainerWithOneSummaryOption(String inherited, String expected)
      throws Exception {
    try (var environment = new CdcEnvironment(3, CdcEnvironment.CaptureProfile.SHARED_PRESSURE,
        inherited)) {
      assertEquals(3, environment.brokers.size());
      assertEquals(3, environment.allWorkers().size());
      for (var broker : environment.brokers) {
        assertEquals(expected, broker.getEnvMap().get("KAFKA_OPTS"), "Kafka broker launch");
      }
      for (var worker : environment.allWorkers()) {
        assertEquals(expected, worker.getEnvMap().get("KAFKA_OPTS"), "Connect worker launch");
      }
    }
  }

  @Test
  void explicitCriticalProfileRequiresRunOwnedProvisioningBeforeStartup() throws Exception {
    try (var environment = new CdcEnvironment(1, CdcEnvironment.CaptureProfile.CRITICAL, null)) {
      assertEquals("simplematch_run_" + environment.runId.replace("-", ""),
          environment.postgres.getDatabaseName());
      assertThrows(IllegalArgumentException.class, () -> environment.start(null));
      assertFalse(environment.postgres.isRunning());
      assertTrue(environment.brokers.stream().noneMatch(broker -> broker.isRunning()));
      assertTrue(environment.allWorkers().stream().noneMatch(worker -> worker.isRunning()));
    }
  }

  @Test
  void everyDebeziumWorkerUsesActualConnectInternalTopicReplication() throws Exception {
    for (var profile : CdcEnvironment.CaptureProfile.values()) {
      final int replication = profile == CdcEnvironment.CaptureProfile.CRITICAL ? 1 : 3;
      try (var environment = new CdcEnvironment(replication, profile, null)) {
        final String expected = Integer.toString(replication);
        for (var worker : environment.allWorkers()) {
          for (String setting : java.util.List.of(
              "CONNECT_CONFIG_STORAGE_REPLICATION_FACTOR",
              "CONNECT_OFFSET_STORAGE_REPLICATION_FACTOR",
              "CONNECT_STATUS_STORAGE_REPLICATION_FACTOR")) {
            assertEquals(expected, worker.getEnvMap().get(setting),
                () -> profile + " worker must configure Debezium's effective " + setting);
          }
        }
      }
    }
  }

  @Test
  void marketDataRecoveryWorkersAdvertiseTheirRoutableNetworkAliases() throws Exception {
    try (var environment = CdcEnvironment.marketDataRecovery()) {
      assertEquals("connect", environment.workers.get(0).getEnvMap().get("ADVERTISED_HOST_NAME"));
      assertEquals(
          "connect-peer", environment.workers.get(1).getEnvMap().get("ADVERTISED_HOST_NAME"));
    }
  }

  private static Stream<Arguments> inheritedOptions() {
    final String instrumented = OTHER_OPTIONS + " " + SUMMARY;
    return Stream.of(
        Arguments.of(null, SUMMARY),
        Arguments.of(OTHER_OPTIONS, instrumented),
        Arguments.of(instrumented, instrumented),
        Arguments.of(OTHER_OPTIONS + " " + SUMMARY + " " + SUMMARY, instrumented),
        Arguments.of("-Dfixture.first=one -XX:NativeMemoryTracking=off -Dfixture.second=two",
            instrumented),
        Arguments.of("-XX:NativeMemoryTracking=detail " + OTHER_OPTIONS, instrumented));
  }
}
