package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;

final class KubernetesMarketDataRecoveryOwnershipTest {
  private static final ObjectMapper JSON = new ObjectMapper();

  @Test
  void criticalAndMarketDataConnectWorkersMustHaveSeparateDurableGroupsAndTopics()
      throws Exception {
    final var market = env("market-data-group", "market-data");
    final var critical = env("critical-group", "critical");
    KubernetesMarketDataConnectPolicy.requireSeparatedConnectWorkers(market, critical);
    assertThrows(
        AssertionError.class,
        () -> KubernetesMarketDataConnectPolicy.requireSeparatedConnectWorkers(
            env("critical-group", "market-data"), critical));
    assertThrows(
        AssertionError.class,
        () -> KubernetesMarketDataConnectPolicy.requireSeparatedConnectWorkers(
            env("market-data-group", "critical"), critical));
    assertThrows(
        AssertionError.class,
        () -> KubernetesMarketDataConnectPolicy.requireSeparatedConnectWorkers(
            withoutReplicationFactor(), critical));
  }

  @Test
  void requiresLiveReadyPodForNamedWorker() throws Exception {
    final var ready = JSON.readTree(
        """
        {"metadata":{"uid":"run-pod"},
         "status":{"phase":"Running","containerStatuses":[
           {"name":"market-data-connect","ready":true}]}}
        """);
    KubernetesMarketDataConnectPolicy.requireReadyWorker(ready, "market-data-connect");
    final var notReady = ready.deepCopy();
    ((ObjectNode) notReady.at("/status/containerStatuses/0")).put("ready", false);
    assertThrows(AssertionError.class,
        () -> KubernetesMarketDataConnectPolicy.requireReadyWorker(
            notReady, "market-data-connect"));
    final var terminating = ready.deepCopy();
    ((ObjectNode) terminating.at("/metadata")).put("deletionTimestamp", "2026-11-28T00:00:00Z");
    assertThrows(AssertionError.class,
        () -> KubernetesMarketDataConnectPolicy.requireReadyWorker(
            terminating, "market-data-connect"));
  }

  private static JsonNode withoutReplicationFactor() throws Exception {
    final var result = (ObjectNode) env("market-data-group", "market-data");
    result.remove("CONNECT_STATUS_STORAGE_REPLICATION_FACTOR");
    return result;
  }

  private static JsonNode env(String group, String topic) {
    return JSON.createObjectNode()
        .put("GROUP_ID", group)
        .put("CONFIG_STORAGE_TOPIC", topic + "-configs")
        .put("OFFSET_STORAGE_TOPIC", topic + "-offsets")
        .put("STATUS_STORAGE_TOPIC", topic + "-status")
        .put("CONNECT_CONFIG_STORAGE_REPLICATION_FACTOR", "3")
        .put("CONNECT_OFFSET_STORAGE_REPLICATION_FACTOR", "3")
        .put("CONNECT_STATUS_STORAGE_REPLICATION_FACTOR", "3");
  }
}
