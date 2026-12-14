package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.simplematch.marketreference.MatchingTopologyProfile;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Rejects false Pod replacement and missing in-process durable cursor restoration. */
class KubernetesConsumerRestartTest {
  private static final String SOURCE_ID = "AAAAAAAAAAAAAAAAAAAAAQ";
  private static final MatchingTopologyProfile PROFILE = MatchingTopologyProfile.LOCAL_5_400;
  private final ObjectMapper json = new ObjectMapper();

  @Test
  void rejectsWrongRunOrImageAndDoesNotTreatUnreadyPodAsRecovered() throws Exception {
    final var pod = pod();
    final var owner = KubernetesConsumerRestart.requireOwner(pod, "run-1", "image:locked");
    assertEquals("persistence-a", owner.name());
    assertEquals("rs-1", owner.replicaSetUid());
    assertTrue(owner.ready());
    assertThrows(AssertionError.class, () ->
        KubernetesConsumerRestart.requireOwner(pod, "another-run", "image:locked"));
    assertThrows(AssertionError.class, () ->
        KubernetesConsumerRestart.requireOwner(pod, "run-1", "image:other"));
    final var unready = pod.deepCopy();
    ((ObjectNode) unready.at("/status/containerStatuses/0")).put("ready", false);
    assertFalse(KubernetesConsumerRestart.requireOwner(unready, "run-1", "image:locked").ready());
  }

  @Test
  void replicaSetMustBeOwnedByTheCurrentDeployment() throws Exception {
    final var owner = KubernetesConsumerRestart.requireOwner(pod(), "run-1", "image:locked");
    final var replicaSet =
        json.readTree(
            """
            {"metadata":{"uid":"rs-1","labels":{"simplematch.io/verification-run":"run-1"},
               "ownerReferences":[{"kind":"Deployment","name":"persistence",
                 "uid":"deployment-1","controller":true}]},
             "spec":{"selector":{"matchLabels":{"app.kubernetes.io/name":"persistence"}},
               "template":{"spec":{"containers":[{"image":"image:locked"}]}}}}
            """);
    KubernetesConsumerRestart.requireReplicaSetOwner(replicaSet, owner, "run-1",
        "deployment-1", "image:locked");
    final var wrong = replicaSet.deepCopy();
    ((ObjectNode) wrong.at("/metadata/ownerReferences/0")).put("uid", "foreign-deployment");
    assertThrows(AssertionError.class, () -> KubernetesConsumerRestart.requireReplicaSetOwner(
        wrong, owner, "run-1", "deployment-1", "image:locked"));
  }

  @Test
  void singlePersistenceReplicaReplacementRequiresNewUidAndSameReplicaSet() {
    final var removed = new KubernetesConsumerRestart.Owner("old", "uid-1", "rs-1", "rs-name",
        "node-1", "image-id", true);
    final var replacement = new KubernetesConsumerRestart.Owner("new", "uid-3", "rs-1", "rs-name",
        "node-1", "image-id", true);
    assertEquals(replacement, KubernetesConsumerRestart.requireReplacement(removed,
        List.of(replacement)));
    assertThrows(AssertionError.class, () -> KubernetesConsumerRestart.requireReplacement(
        removed, List.of(removed)));
    assertThrows(AssertionError.class, () -> KubernetesConsumerRestart.requireReplacement(
        removed, List.of(removed, replacement)));
    assertThrows(AssertionError.class, () -> KubernetesConsumerRestart.requireReplacement(
        removed, List.of()));
    final var otherReplicaSet = new KubernetesConsumerRestart.Owner("new", "uid-3", "rs-2",
        "rs-other",
        "node-1", "image-id", true);
    assertThrows(AssertionError.class, () -> KubernetesConsumerRestart.requireReplacement(
        removed, List.of(otherReplicaSet)));
    final var notReady = new KubernetesConsumerRestart.Owner("new", "uid-3", "rs-1", "rs-name",
        "node-1", "image-id", false);
    assertThrows(AssertionError.class, () -> KubernetesConsumerRestart.requireReplacement(
        removed, List.of(notReady)));
  }

  @Test
  void restoredCursorMustMatchDurableNextOffset() throws Exception {
    final var progress = progress();
    final var valid = status();
    KubernetesConsumerRestart.requireRestoredOffsets(progress, valid, PROFILE);
    for (var invalid : List.of(
        status().put("quarantined", true),
        status().putNull("sourceTopicId"),
        status().put("sourceTopicId", "AAAAAAAAAAAAAAAAAAAAAg"))) {
      reject(progress, invalid);
    }
    final var missingId = status();
    missingId.remove("sourceTopicId");
    reject(progress, missingId);
    for (var wrongOffset : List.of(json.getNodeFactory().numberNode(11),
        json.getNodeFactory().textNode("12"), json.getNodeFactory().numberNode(-1))) {
      final var invalid = status();
      ((ObjectNode) invalid.get("committedOffsets")).set("3", wrongOffset);
      reject(progress, invalid);
    }
    final var missing = status();
    ((ObjectNode) missing.get("committedOffsets")).remove("0");
    reject(progress, missing);
  }

  @Test
  void localProfileRequiresAllPinnedPartitionsAndPriorVisibleTraffic() {
    final var incomplete = progress();
    incomplete.remove(0);
    reject(incomplete, status());
    for (int wrongPartition : new int[] {3, 5}) {
      final var invalid = progress();
      ((ObjectNode) invalid.get(4)).put("partition_id", wrongPartition);
      reject(invalid, status());
    }
    for (String wrongId : List.of("AAAAAAAAAAAAAAAAAAAAAA", "invalid",
        "AAAAAAAAAAAAAAAAAAAAAg")) {
      final var invalid = progress();
      ((ObjectNode) invalid.get(0)).put("source_topic_id", wrongId);
      reject(invalid, status());
    }
    final var empty = progress();
    ((ObjectNode) empty.get(3)).put("last_processed_offset", -1).putNull("last_event_id");
    reject(empty, status());
    final var notPinned = progress();
    ((ObjectNode) notPinned.get(0)).putNull("source_topic_id");
    reject(notPinned, status());
    final var missingEvent = progress();
    ((ObjectNode) missingEvent.get(3)).putNull("last_event_id");
    reject(missingEvent, status());
    final var emptyWithEvent = progress();
    ((ObjectNode) emptyWithEvent.get(0)).put("last_event_id", "a".repeat(64));
    reject(emptyWithEvent, status());
  }

  private static void reject(JsonNode progress, JsonNode status) {
    assertThrows(AssertionError.class, () ->
        KubernetesConsumerRestart.requireRestoredOffsets(progress, status, PROFILE));
  }

  private ArrayNode progress() {
    final var rows = json.createArrayNode();
    for (int partition = 0; partition < PROFILE.partitionCount(); partition++) {
      final var row = rows.addObject().put("partition_id", partition)
          .put("source_topic_id", SOURCE_ID);
      if (partition == 3) {
        row.put("last_processed_offset", 11).put("last_event_id", "a".repeat(64));
      } else {
        row.put("last_processed_offset", -1).putNull("last_event_id");
      }
    }
    return rows;
  }

  private ObjectNode status() {
    final var status = json.createObjectNode().put("quarantined", false)
        .put("sourceTopicId", SOURCE_ID);
    final var active = status.putObject("committedOffsets");
    for (int partition = 0; partition < PROFILE.partitionCount(); partition++) {
      active.put(Integer.toString(partition), partition == 3 ? 12 : 0);
    }
    return status;
  }

  private JsonNode pod() throws Exception {
    return json.readTree(
        """
        {"metadata":{"name":"persistence-a","uid":"uid-1",
           "labels":{"simplematch.io/verification-run":"run-1"},
           "ownerReferences":[{"kind":"ReplicaSet","uid":"rs-1",
             "name":"rs-name","controller":true}]},
         "spec":{"nodeName":"worker-1","containers":[{"name":"persistence",
           "image":"image:locked"}]},
         "status":{"phase":"Running","conditions":[{"type":"Ready","status":"True"}],
           "containerStatuses":[{"name":"persistence","ready":true,
             "imageID":"sha256:locked"}]}}
        """);
  }
}
