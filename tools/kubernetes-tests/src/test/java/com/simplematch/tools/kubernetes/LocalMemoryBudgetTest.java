package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.simplematch.marketreference.MatchingTopologyProfile;
import java.util.List;
import java.util.Locale;
import org.junit.jupiter.api.Test;

/** Exercises the Local memory contract independently of a live Kubernetes cluster. */
class LocalMemoryBudgetTest {
  private static final ObjectMapper JSON = new ObjectMapper();

  @Test
  void parsesExactDecimalAndBinaryKubernetesMemoryQuantities() {
    assertEquals(1_073_741_824L, LocalMemoryBudget.bytes("1Gi"));
    assertEquals(1_000_000_000L, LocalMemoryBudget.bytes("1G"));
    assertEquals(536_870_912L, LocalMemoryBudget.bytes("512Mi"));
    assertThrows(IllegalArgumentException.class, () -> LocalMemoryBudget.bytes("2bad"));
    assertThrows(IllegalArgumentException.class, () -> LocalMemoryBudget.bytes("-1Gi"));
  }

  @Test
  void topologySelectorCannotClaimStandardAgainstLocalManifest()
      throws Exception {
    final var platform =
        object(
            """
            {"kind":"ConfigMap","metadata":{"name":"simplematch-platform-config"},
            "data":{"application.yaml":"simplematch:\\n  matching:\\n    topology-profile: LOCAL_5_400\\n"}}
            """);
    KubernetesPrerequisites.requireSelectedTopology(List.of(platform),
        MatchingTopologyProfile.LOCAL_5_400);
    assertThrows(IllegalStateException.class,
        () -> KubernetesPrerequisites.requireSelectedTopology(List.of(platform),
            MatchingTopologyProfile.STANDARD_15_150));
  }

  @Test
  void localFiveOwnerVerificationCannotTouchDedicatedClusterEvenBeforePreflight() {
    assertThrows(IllegalStateException.class, () -> KubernetesPrerequisites.requireLocalMode(
        MatchingTopologyProfile.LOCAL_5_400, KindMode.DEDICATED));
    KubernetesPrerequisites.requireLocalMode(
        MatchingTopologyProfile.LOCAL_5_400, KindMode.DISPOSABLE);
    KubernetesPrerequisites.requireLocalMode(
        MatchingTopologyProfile.STANDARD_15_150, KindMode.DEDICATED);
  }

  @Test
  void plannedMaximumCountsAllReplicasSurgeAndTheLargestStagedJob() throws Exception {
    final var deployment =
        object(
            """
            {"kind":"Deployment","metadata":{"name":"app"},"spec":{"replicas":2,
             "template":{"spec":{"containers":[{"name":"app","resources":
             {"requests":{"memory":"128Mi"},"limits":{"memory":"1Gi"}}}]}}}}
            """);
    final var job =
        object(
            """
            {"kind":"Job","metadata":{"name":"migration"},"spec":{"parallelism":1,
             "template":{"spec":{"containers":[{"name":"flyway","resources":
             {"requests":{"memory":"128Mi"},"limits":{"memory":"2Gi"}}}]}}}}
            """);
    final var plan = LocalMemoryBudget.plan(List.of(deployment, job), List.of());
    assertEquals(2_147_483_648L, plan.steadyBytes());
    assertEquals(5_368_709_120L, plan.plannedMaximumBytes());
  }

  @Test
  void concurrentStandaloneHelpersAreSummedWithTheLargestStagedJob() throws Exception {
    final var job =
        object(
            """
            {"kind":"Job","metadata":{"name":"migration"},"spec":{"template":{"spec":
            {"containers":[{"name":"migrate","resources":{"requests":{"memory":"128Mi"},
            "limits":{"memory":"2Gi"}}}]}}}}
            """);
    final var helper =
        object(
            """
            {"kind":"Pod","metadata":{"name":"observer"},"spec":{"containers":[
            {"name":"watch","resources":{"requests":{"memory":"128Mi"},
            "limits":{"memory":"512Mi"}}}]}}
            """);
    final var helper2 = helper.deepCopy();
    ((ObjectNode) helper2.path("metadata"))
        .put("name", "observer-2");
    final var plan = LocalMemoryBudget.plan(List.of(job), List.of(helper, helper2));
    assertEquals(3_221_225_472L, plan.plannedMaximumBytes());
  }

  @Test
  void plannedLocalHelpersIncludeBothBoundedPausedAccountPublisherJobs() {
    final var publisherV2 = KubernetesPrerequisites.pausedAccountPublisherJob(
        "query-paused-account-events-v2");
    final var publisherV3 = KubernetesPrerequisites.pausedAccountPublisherJob(
        "query-paused-account-events-v3");
    for (var publisher : List.of(publisherV2, publisherV3)) {
      final var resources = publisher.at("/spec/template/spec/containers/0/resources");
      assertEquals("128Mi", resources.at("/requests/memory").asText());
      assertEquals("512Mi", resources.at("/limits/memory").asText());
    }
    final var plan = LocalMemoryBudget.plan(List.of(), List.of(publisherV2, publisherV3));
    assertEquals(536_870_912L, plan.plannedMaximumBytes());
    assertEquals(2, plan.workloads().size());
    assertTrue(plan.workloads().containsKey("Job/query-paused-account-events-v2"));
    assertTrue(plan.workloads().containsKey("Job/query-paused-account-events-v3"));
    ((ObjectNode) publisherV2.at(
        "/spec/template/spec/containers/0/resources/limits")).remove("memory");
    assertThrows(IllegalStateException.class,
        () -> LocalMemoryBudget.plan(List.of(), List.of(publisherV2)));
  }

  @Test
  void restartableInitSidecarOverlapsEveryFollowingNormalInit() throws Exception {
    final var spec =
        object(
            """
            {"containers":[{"name":"app","resources":{"requests":{"memory":"64Mi"},
              "limits":{"memory":"128Mi"}}}],"initContainers":[
              {"name":"sidecar","restartPolicy":"Always","resources":{
                "requests":{"memory":"128Mi"},"limits":{"memory":"256Mi"}}},
              {"name":"migrate","resources":{"requests":{"memory":"256Mi"},
                "limits":{"memory":"512Mi"}}}]}
            """);
    final var footprint = LocalMemoryFootprint.of(spec, true);
    assertEquals(402_653_184L, footprint.requestBytes());
    assertEquals(805_306_368L, footprint.limitBytes());
  }

  @Test
  void explicitlyUnschedulableOwnedPodFailsRatherThanPassingAsPending() throws Exception {
    final var pod =
        object(
            """
            {"metadata":{"name":"publisher"},"status":{"phase":"Pending",
              "conditions":[{"type":"PodScheduled","status":"False",
                "reason":"Unschedulable","message":"Insufficient memory"}]}}
            """);
    assertThrows(LocalMemoryBudget.ActualFailure.class,
        () -> LocalMemoryPodLifecycle.requireHealthy(pod, "Pending"));
  }

  @Test
  void plannedInventoryRejectsMissingDeclarationsButDoesNotCapTotalMemory() throws Exception {
    final var missing =
        object(
            """
            {"kind":"Pod","metadata":{"name":"helper"},"spec":{"containers":[
             {"name":"helper","resources":{"requests":{"memory":"1Mi"}}}]}}
            """);
    assertThrows(IllegalStateException.class,
        () -> LocalMemoryBudget.plan(List.of(), List.of(missing)));
    final var huge =
        object(
            """
            {"kind":"StatefulSet","metadata":{"name":"matching"},"spec":{"replicas":5,
             "template":{"spec":{"containers":[{"name":"matching","resources":
             {"requests":{"memory":"1Gi"},"limits":{"memory":"8Gi"}}}]}}}}
            """);
    final var plan = LocalMemoryBudget.plan(List.of(huge), List.of());
    assertEquals(42_949_672_960L, plan.plannedMaximumBytes());
    // A large declared aggregate is evidence, not a fixed-budget failure.
  }

  @Test
  void unmodeledPodCreatingControllersMustBeAccountedForInInventory() throws Exception {
    final var cronJob =
        object(
            """
            {"kind":"CronJob","metadata":{"name":"account-service"},"spec":{"jobTemplate":
            {"spec":{"template":{"spec":{"containers":[{"name":"batch","resources":
            {"requests":{"memory":"1Gi"},"limits":{"memory":"40Gi"}}}]}}}}}}
            """);
    final var replicaSet =
        object(
            """
            {"kind":"ReplicaSet","metadata":{"name":"risk-service"},"spec":{"replicas":1,
            "template":{"spec":{"containers":[{"name":"app","resources":
            {"requests":{"memory":"1Gi"},"limits":{"memory":"40Gi"}}}]}}}}
            """);
    final var replicationController =
        object(
            """
            {"kind":"ReplicationController","metadata":{"name":"persistence"},
            "spec":{"replicas":1,"template":{"spec":{"containers":[{"name":"app","resources":
            {"requests":{"memory":"1Gi"},"limits":{"memory":"40Gi"}}}]}}}}
            """);
    for (var workload : List.of(cronJob, replicaSet, replicationController)) {
      final var failure = assertThrows(IllegalStateException.class,
          () -> LocalMemoryBudget.plan(List.of(workload), List.of()));
      assertEquals("Unmodeled Local resource kind: " + workload.path("kind").asText(),
          failure.getMessage());
    }
  }

  @Test
  void knownNonPodInfrastructureDoesNotContributeToDeclaredMemoryInventory() {
    final var resources = List.of("ConfigMap", "Lease", "NetworkPolicy",
        "PodDisruptionBudget", "Role", "RoleBinding", "Service", "ServiceAccount")
        .stream().map(kind -> {
          final var document = JSON.createObjectNode().put("kind", kind);
          document.putObject("metadata").put("name", kind.toLowerCase(Locale.ROOT));
          return (JsonNode) document;
        }).toList();
    assertEquals(0L, LocalMemoryBudget.plan(resources, List.of()).plannedMaximumBytes());
  }

  @Test
  void liveInventoryCountsRunningAndPendingPodsButOnlyExcludesCompletedJobs() throws Exception {
    final JsonNode pods =
        object(
            """
            {"items":[
              {"metadata":{"name":"app-0","uid":"a","namespace":"run",
                "labels":{"simplematch.io/verification-run":"run-id"}},
               "spec":{"nodeName":"node-1","containers":[{"name":"app","resources":
                 {"requests":{"memory":"128Mi"},"limits":{"memory":"1Gi"}}}]},
               "status":{"phase":"Running","containerStatuses":[{"name":"app",
                 "ready":true,"restartCount":0}]}},
              {"metadata":{"name":"waiter","uid":"b","namespace":"run",
                "labels":{"simplematch.io/verification-run":"run-id"}},
               "spec":{"nodeName":"node-1","containers":[{"name":"app","resources":
                 {"requests":{"memory":"128Mi"},"limits":{"memory":"512Mi"}}}]},
               "status":{"phase":"Pending"}},
              {"metadata":{"name":"job-1","uid":"c","namespace":"run",
                "labels":{"simplematch.io/verification-run":"run-id"},
                "ownerReferences":[{"kind":"Job","name":"seed","uid":"job-id"}]},
               "spec":{"nodeName":"node-1","containers":[{"name":"seed","resources":
                 {"requests":{"memory":"128Mi"},"limits":{"memory":"2Gi"}}}]},
               "status":{"phase":"Succeeded"}}]}
            """);
    final JsonNode completed =
        object(
            """
            {"items":[{"kind":"Job","metadata":{"name":"seed","uid":"job-id",
              "labels":{"simplematch.io/verification-run":"run-id"}},
              "status":{"conditions":[{"type":"Complete","status":"True"}]}}]}
            """);
    final JsonNode nodes =
        object(
            """
            {"items":[{"metadata":{"name":"node-1"},"status":{
              "allocatable":{"memory":"4Gi"},
              "conditions":[{"type":"Ready","status":"True"},
                            {"type":"MemoryPressure","status":"False"}]}}]}
            """);
    final var live = LocalMemoryBudget.live(pods, completed, nodes, pods,
        "run", "run-id");
    assertEquals(1_610_612_736L, live.liveLimitBytes());
    assertEquals(2, live.pods().size());
    assertTrue(live.pods().stream().anyMatch(pod -> "Pending".equals(pod.phase())));
  }

  @Test
  void healthyLargeLiveDeploymentIsNotRejectedByAnArbitraryGlobalCap() throws Exception {
    final JsonNode pods =
        object(
            """
            {"items":[{"metadata":{"name":"large","uid":"uid","namespace":"run",
              "labels":{"simplematch.io/verification-run":"run-id"}},
              "spec":{"nodeName":"node-1","containers":[{"name":"app","resources":{
                "requests":{"memory":"8Gi"},"limits":{"memory":"40Gi"}}}]},
              "status":{"phase":"Running","containerStatuses":[{"name":"app",
                "ready":true,"restartCount":0}]}}]}
            """);
    final JsonNode nodes =
        object(
            """
            {"items":[{"metadata":{"name":"node-1"},"status":{
              "allocatable":{"memory":"64Gi"},
              "conditions":[{"type":"Ready","status":"True"},
                            {"type":"MemoryPressure","status":"False"}]}}]}
            """);
    final var live = LocalMemoryBudget.live(pods, object("{\"items\":[]}"),
        nodes, pods, "run", "run-id");
    assertEquals(42_949_672_960L, live.liveLimitBytes());
  }

  @Test
  void liveInventoryRejectsForeignPodsUnboundedContainersAndNodeOvercommit() throws Exception {
    final JsonNode pods =
        object(
            """
            {"items":[{"metadata":{"name":"app","uid":"uid","namespace":"run",
              "labels":{"simplematch.io/verification-run":"run-id"}},
              "spec":{"nodeName":"node-1","containers":[{"name":"app","resources":
                {"requests":{"memory":"2Gi"},"limits":{"memory":"3Gi"}}}]},
              "status":{"phase":"Running"}}]}
            """);
    final JsonNode nodes =
        object(
            """
            {"items":[{"metadata":{"name":"node-1"},
              "status":{"allocatable":{"memory":"1Gi"},
              "conditions":[{"type":"Ready","status":"True"},
                            {"type":"MemoryPressure","status":"False"}]}}]}
            """);
    assertThrows(IllegalStateException.class,
        () -> LocalMemoryBudget.live(pods, object("{\"items\":[]}"), nodes, pods,
            "run", "run-id"));
    final var unowned = pods.deepCopy();
    ((ObjectNode) unowned.at(
        "/items/0/metadata/labels")).put("simplematch.io/verification-run", "foreign");
    assertThrows(IllegalStateException.class,
        () -> LocalMemoryBudget.live(unowned, object("{\"items\":[]}"), nodes, unowned,
            "run", "run-id"));
  }

  @Test
  void excludesOnlySuccessfullyTerminatedExactImageProbe() throws Exception {
    final JsonNode pods =
        object(
            """
            {"items":[{"metadata":{"name":"image-probe-17","uid":"probe-uid",
            "namespace":"run","labels":{"simplematch.io/verification-run":"run-id"}},
            "spec":{"nodeName":"node-1","restartPolicy":"Never","containers":[{
            "name":"probe","resources":{"requests":{"memory":"128Mi"},
            "limits":{"memory":"512Mi"}}}]},"status":{"phase":"Succeeded",
            "containerStatuses":[{"name":"probe","state":{"terminated":{"exitCode":0}}}]}}]}
            """);
    final JsonNode nodes =
        object(
            """
            {"items":[{"metadata":{"name":"node-1"},"status":{"allocatable":
            {"memory":"4Gi"},"conditions":[{"type":"Ready","status":"True"},
            {"type":"MemoryPressure","status":"False"}]}}]}
            """);
    final var live = LocalMemoryBudget.live(pods, object("{\"items\":[]}"), nodes,
        pods, "run", "run-id");
    assertEquals(0, live.liveLimitBytes());
    final var bad = pods.deepCopy();
    ((ObjectNode) bad.at(
        "/items/0/status/containerStatuses/0/state/terminated")).put("exitCode", 1);
    assertThrows(IllegalStateException.class,
        () -> LocalMemoryBudget.live(bad, object("{\"items\":[]}"), nodes,
            bad, "run", "run-id"));
  }

  private static JsonNode object(String json) throws Exception {
    return JSON.readTree(json);
  }
}
