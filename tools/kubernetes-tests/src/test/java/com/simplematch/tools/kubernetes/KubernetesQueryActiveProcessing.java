package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** Releases an actual public FIX IOC while Query has no Pod or surviving old CRI task. */
final class KubernetesQueryActiveProcessing {
  private final KubernetesBusinessEnvironment.PublicOrder context;
  private final KubernetesCriticalIoc criticalIoc;
  private final ObjectMapper json = new ObjectMapper();
  private final Path evidence;
  private String cancelledOrderId;

  KubernetesQueryActiveProcessing(KubernetesBusinessEnvironment.PublicOrder context,
      KubernetesFixCredentials credentials, KubernetesMatchingEvents events,
      RestingBuyKubernetesTest.Order selected, UUID account) throws Exception {
    this.context = context;
    criticalIoc = new KubernetesCriticalIoc(context, credentials, events, selected, account);
    evidence = Files.createDirectory(context.target().run().evidence().resolve("query-active"));
  }

  void verify() throws Exception {
    final var target = context.target();
    final String orderKey = "R18-IOC-" + target.run().runId();
    final var deployment = ownedDeployment();
    final String uid = deployment.path("metadata").path("uid").asText();
    assertFalse(uid.isBlank());
    assertEquals(1, deployment.path("spec").path("replicas").asInt(-1));
    assertEquals(1, deployment.path("status").path("readyReplicas").asInt(-1));
    final var fence = new KubernetesQueryStopFence(context);
    final var prior = fence.capture();
    final var marketDataPods = marketDataSurvivors();
    criticalIoc.withPrepared(orderKey, evidence, prepared -> {
      context.admission().open(target, "r18-ioc-ready");
      final var before = prepared.positions();
      Files.write(evidence.resolve("source-before.json"), json.writeValueAsBytes(before));
      requireDeployment(uid);
      boolean scaled = true;
      try {
        target.client().run("", "scale", "deployment/query-service", "--replicas=0");
        fence.awaitStopped(prior, Duration.ofSeconds(20));
        assertEquals(marketDataPods, marketDataSurvivors(),
            "Market Data workloads stopped when Query reached zero Pods");
        Files.write(evidence.resolve("old-query-tasks.json"), json.writeValueAsBytes(prior));
        assertZero(uid, fence, prior);
        assertEquals(marketDataPods, marketDataSurvivors(),
            "Unified Market Data lost its original live Pod during Query outage");
        // Refresh Gateway's business safety observation while the client remains at its
        // public FIX release barrier; Query is deliberately still absent.
        context.admission().open(target, "r18-ioc-zero-query");
        final var facts = prepared.releaseAndObserve(before, "query-ioc");
        cancelledOrderId = facts.get("admission").path("orderId").asText();
        assertZero(uid, fence, prior);
        final var report = new HashMap<String, Object>(facts);
        report.put("queryPodCount", 0);
        report.put("oldQueryTasksStopped", true);
        Files.write(evidence.resolve("zero-pod-ioc.json"), json.writeValueAsBytes(report));
      } finally {
        if (scaled) {
          requireDeployment(uid);
          target.client().run("", "scale", "deployment/query-service", "--replicas=1");
          target.client().execute("", Duration.ofMinutes(3), "rollout", "status",
              "deployment/query-service", "--timeout=180s").checked();
          final var restored = requireDeployment(uid);
          assertEquals(1, restored.path("status").path("readyReplicas").asInt(-1));
          context.workloadImages().verifySelected(target.client(), target.run(),
              "query-active-restored", "query-service", 1);
        }
      }
    });
  }

  String cancelledOrderId() {
    if (cancelledOrderId == null || !Files.exists(evidence.resolve("zero-pod-ioc.json"))) {
      throw new IllegalStateException("real Y IOC cancellation was not verified");
    }
    return cancelledOrderId;
  }

  private JsonNode ownedDeployment() throws Exception {
    final var value = context.target().client().read(
        "get", "deployment", "query-service", "-o", "json");
    assertEquals(context.target().run().runId(), value.path("metadata").path("labels")
        .path(OwnedNamespace.OWNER_LABEL).asText());
    assertEquals(context.target().replacements().get("simplematch/query-service:local"),
        value.at("/spec/template/spec/containers/0/image").asText());
    return value;
  }

  /** Retains a distinct positive liveness check for independent Market Data workloads. */
  private Map<String, String> marketDataSurvivors() throws Exception {
    final var result = new HashMap<String, String>();
    for (String workload : List.of("unified-market-data")) {
      final var deployment = context.target().client().read(
          "get", "deployment", workload, "-o", "json");
      assertEquals(context.target().run().runId(), deployment.path("metadata")
          .path("labels").path(OwnedNamespace.OWNER_LABEL).asText());
      final int desired = deployment.path("spec").path("replicas").asInt(-1);
      assertTrue(
          desired > 0 && deployment.path("status").path("readyReplicas").asInt(-1) == desired,
          "Market Data workload lost Ready replicas during Query outage");
      final var pods = context.target().client().read("get", "pods", "-l",
          "app.kubernetes.io/name=" + workload + ","
              + OwnedNamespace.OWNER_LABEL + "=" + context.target().run().runId(),
          "-o", "json").required("items");
      assertEquals(desired, pods.size(), "Market Data Pod count changed during Query outage");
      for (var pod : pods) {
        assertEquals("Running", pod.path("status").path("phase").asText());
        assertTrue(pod.at("/status/containerStatuses/0/ready").asBoolean(false),
            "Market Data Pod was not serving");
        final String uid = pod.path("metadata").path("uid").asText();
        assertFalse(uid.isBlank());
        result.put(workload + ":" + uid, uid);
      }
    }
    return Map.copyOf(result);
  }

  private JsonNode requireDeployment(String uid) throws Exception {
    final var value = ownedDeployment();
    assertEquals(uid, value.path("metadata").path("uid").asText(),
        "Query Deployment owner changed during the active fault");
    return value;
  }

  private void assertZero(String uid, KubernetesQueryStopFence fence,
      List<KubernetesQueryStopFence.Task> prior) throws Exception {
    assertEquals(0, requireDeployment(uid).path("spec").path("replicas").asInt(-1));
    fence.awaitStopped(prior, Duration.ofSeconds(20));
  }
}
