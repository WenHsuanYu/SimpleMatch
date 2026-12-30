package com.simplematch.tools.dependencies;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

/** Verifies the CDC fixture's provisioning and network contracts. */
final class CdcEnvironmentConfigurationTest {
  @Test
  void explicitCriticalProfileRequiresRunOwnedProvisioningBeforeStartup() throws Exception {
    try (var environment = new CdcEnvironment(1)) {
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
    for (int replication : new int[] {1, 3}) {
      try (var environment = new CdcEnvironment(replication)) {
        final String expected = Integer.toString(replication);
        for (var worker : environment.allWorkers()) {
          for (String setting : java.util.List.of(
              "CONNECT_CONFIG_STORAGE_REPLICATION_FACTOR",
              "CONNECT_OFFSET_STORAGE_REPLICATION_FACTOR",
              "CONNECT_STATUS_STORAGE_REPLICATION_FACTOR")) {
            assertEquals(expected, worker.getEnvMap().get(setting),
                () -> "RF" + replication + " worker must configure Debezium's " + setting);
          }
        }
      }
    }
  }

  @Test
  void criticalWorkerAdvertisesItsRoutableNetworkAlias() throws Exception {
    try (var environment = new CdcEnvironment(1)) {
      assertEquals("connect", environment.worker.getEnvMap().get("ADVERTISED_HOST_NAME"));
    }
  }

}
