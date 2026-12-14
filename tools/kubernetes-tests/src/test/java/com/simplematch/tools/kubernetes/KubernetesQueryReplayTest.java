package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.simplematch.marketreference.MatchingTopologyProfile;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/** Ensures replay cannot pass with missing source partitions or uncommitted consumer progress. */
class KubernetesQueryReplayTest {
  private static final String TOPIC = "matching.events";
  private static final MatchingTopologyProfile LOCAL =
      MatchingTopologyProfile.LOCAL_5_400;

  @Test
  void localProfileRequiresExactlyFiveIndependentSourcePartitions() {
    final var local = MatchingTopologyProfile.LOCAL_5_400;
    final String complete = IntStream.range(0, 5)
        .mapToObj(partition -> TOPIC + ":" + partition + ":" + (partition + 1))
        .collect(Collectors.joining("\n"));
    final var expected = KubernetesQueryReplay.parseOffsets(local, TOPIC, complete);
    assertEquals(5, expected.size());
    assertEquals(5L, expected.get(4));
    assertThrows(IllegalArgumentException.class,
        () -> KubernetesQueryReplay.parseOffsets(local, TOPIC, complete + "\n" + TOPIC + ":5:1"));
    assertThrows(IllegalArgumentException.class,
        () -> KubernetesQueryReplay.parseOffsets(local, TOPIC, complete.substring(
            0, complete.lastIndexOf('\n'))));
    assertTrue(KubernetesQueryReplay.groupCaughtUp(local, TOPIC,
        IntStream.range(0, 5)
            .mapToObj(partition -> "query-service-matching-events " + TOPIC + " " + partition
                + " " + (partition + 1) + " " + (partition + 1) + " 0 - - -")
            .collect(Collectors.joining("\n")), expected));
    assertThrows(IllegalArgumentException.class,
        () -> KubernetesQueryReplay.groupCaughtUp(local, TOPIC,
            "query-service-matching-events " + TOPIC + " 5 1 1 0 - - -", expected));
    final var wrong = java.util.Map.of(0, 1L, 1, 2L, 2, 3L, 3, 4L, 5, 5L);
    final String foreign = IntStream.range(0, 5)
        .map(index -> index == 4 ? 5 : index)
        .mapToObj(partition -> "query-service-matching-events " + TOPIC + " " + partition
            + " " + (partition == 5 ? 5 : partition + 1) + " 0 0 - - -")
        .collect(Collectors.joining("\n"));
    assertFalse(KubernetesQueryReplay.groupAtBoundaries(local, TOPIC, foreign, wrong));
  }

  @Test
  void requiresExactKafkaSourceBoundaryAcrossFivePartitions() {
    final String complete = IntStream.range(0, 5)
        .mapToObj(partition -> TOPIC + ":" + partition + ":" + (partition + 1))
        .collect(Collectors.joining("\n"));
    final Map<Integer, Long> expected =
        KubernetesQueryReplay.parseOffsets(LOCAL, TOPIC, complete);
    assertEquals(5, expected.size());
    assertEquals(5L, expected.get(4));
    assertThrows(IllegalArgumentException.class,
        () -> KubernetesQueryReplay.parseOffsets(LOCAL, TOPIC, complete.substring(
            0, complete.lastIndexOf('\n'))));
    assertThrows(IllegalArgumentException.class,
        () -> KubernetesQueryReplay.parseOffsets(
            LOCAL, TOPIC, complete + "\n" + TOPIC + ":0:99"));
    assertThrows(IllegalArgumentException.class,
        () -> KubernetesQueryReplay.parseOffsets(LOCAL, "account.lifecycle", complete));
  }

  @Test
  void reportsNegativeKafkaSourceOffsetWithoutClaimingAnInvalidPartition() {
    final String source = IntStream.range(0, 5)
        .mapToObj(partition -> TOPIC + ":" + partition + ":" + (partition == 3 ? -1 : partition))
        .collect(Collectors.joining("\n"));

    final var failure = assertThrows(IllegalArgumentException.class,
        () -> KubernetesQueryReplay.parseOffsets(LOCAL, TOPIC, source));
    assertEquals("Kafka source boundary contains a negative offset", failure.getMessage());
  }

  @Test
  void reportsDuplicateKafkaSourcePartitionWithoutClaimingAnInvalidPartition() {
    final String source = IntStream.range(0, 5)
        .mapToObj(partition -> TOPIC + ":" + partition + ":" + partition)
        .collect(Collectors.joining("\n"))
        + "\n" + TOPIC + ":3:16";

    final var failure = assertThrows(IllegalArgumentException.class,
        () -> KubernetesQueryReplay.parseOffsets(LOCAL, TOPIC, source));
    assertEquals("Kafka source boundary contains a duplicate partition", failure.getMessage());
  }

  @Test
  void accountConsumerMustCommitAllExactOffsetsWithZeroLag() {
    final String account = "account.lifecycle";
    final Map<Integer, Long> expected = IntStream.range(0, 5).boxed()
        .collect(Collectors.toUnmodifiableMap(index -> index, index -> (long) index + 5));
    final String rows = IntStream.range(0, 5)
        .mapToObj(partition -> "query-service-account-lifecycle " + account + " " + partition
            + " " + (partition + 5) + " " + (partition + 5) + " 0 - - -")
        .collect(Collectors.joining("\n"));
    assertTrue(KubernetesQueryReplay.groupCaughtUp(LOCAL, account, rows, expected));
    assertTrue(KubernetesQueryReplay.groupAtBoundaries(LOCAL, account, rows, expected));
    assertFalse(KubernetesQueryReplay.groupCaughtUp(LOCAL, account,
        rows.replace(account + " 3 8 8 0", account + " 3 7 8 1"), expected));
    assertFalse(KubernetesQueryReplay.groupCaughtUp(LOCAL, account,
        rows.substring(0, rows.lastIndexOf('\n')), expected));
    assertFalse(KubernetesQueryReplay.groupAtBoundaries(LOCAL, account,
        rows.replace(account + " 0 5 5 0", account + " 0 4 5 1"), expected));
  }

  @Test
  void matchingReplayUsesVisibleNextInsteadOfPhysicalLagAndAllowsUncommittedEmptyPartitions() {
    final Map<Integer, Long> nexts = Map.of(0, 5L, 1, 0L, 2, 1L, 3, 0L, 4, 0L);
    final String rows =
        """
        query-service-matching-events matching.events 0 5 6 1 - - -
        query-service-matching-events matching.events 1 - 2 - - - -
        query-service-matching-events matching.events 2 1 1 0 - - -
        query-service-matching-events matching.events 4 0 0 0 - - -
        """;
    assertTrue(KubernetesQueryReplay.groupCaughtUp(LOCAL, TOPIC, rows, nexts));
    assertFalse(KubernetesQueryReplay.groupCaughtUp(LOCAL, TOPIC,
        rows.replace("0 5 6 1", "0 6 6 0"), nexts));
    assertFalse(KubernetesQueryReplay.groupCaughtUp(LOCAL, TOPIC,
        rows.replace("2 1 1 0", "2 - 1 -"), nexts));
    assertFalse(KubernetesQueryReplay.groupCaughtUp(LOCAL, TOPIC,
        rows.replace("1 - 2 -", "1 2 2 0"), nexts));
    assertFalse(KubernetesQueryReplay.groupCaughtUp(LOCAL, TOPIC,
        rows.lines().skip(1).collect(Collectors.joining("\n")), nexts));
    assertThrows(IllegalArgumentException.class, () -> KubernetesQueryReplay.groupCaughtUp(
        LOCAL, TOPIC, rows + "query-service-matching-events matching.events 5 0 0 0 - - -",
        nexts));
  }

  @Test
  void replayRequiresExactPinnedMatchingCheckpointsIncludingAllHiddenPartitions() {
    final String topicId = "AAAAAAAAAAAAAAAAAAAAAQ";
    final Map<Integer, Long> matching = Map.of(0, 5L, 1, 0L, 2, 1L, 3, 0L, 4, 0L);
    final Map<Integer, Long> account = Map.of(0, 3L, 1, 0L, 2, 0L, 3, 0L, 4, 0L);
    final var boundaries = Map.of(TOPIC, matching, "account.lifecycle", account);
    final var rows = new ObjectMapper().createArrayNode();
    for (int partition = 0; partition < 5; partition++) {
      rows.addObject().put("topic", TOPIC).put("partition", partition)
          .put("offset", matching.get(partition) - 1L).put("state", "READY")
          .put("sourceTopicId", topicId);
    }
    rows.addObject().put("topic", "account.lifecycle").put("partition", 0)
        .put("offset", 2L).put("state", "READY").putNull("sourceTopicId");
    assertTrue(KubernetesQueryReplay.checkpointsMatch(rows, boundaries, topicId));
    final var wrong = rows.deepCopy();
    ((ObjectNode) wrong.get(0)).put("offset", 5L); // hidden physical tail, not a visible event
    assertFalse(KubernetesQueryReplay.checkpointsMatch(wrong, boundaries, topicId));
    final var replaced = rows.deepCopy();
    ((ObjectNode) replaced.get(4)).put("sourceTopicId", "AAAAAAAAAAAAAAAAAAAAAg");
    assertFalse(KubernetesQueryReplay.checkpointsMatch(replaced, boundaries, topicId));
    final var incomplete = rows.deepCopy();
    incomplete.remove(3);
    assertFalse(KubernetesQueryReplay.checkpointsMatch(incomplete, boundaries, topicId));
    final var gap = rows.deepCopy();
    ((ObjectNode) gap.get(1)).put("state", "GAP_DETECTED");
    assertFalse(KubernetesQueryReplay.checkpointsMatch(gap, boundaries, topicId));
    final var wrongAccount = rows.deepCopy();
    ((ObjectNode) wrongAccount.get(5)).put("offset", 1L);
    assertFalse(KubernetesQueryReplay.checkpointsMatch(wrongAccount, boundaries, topicId));
  }

  @Test
  void resetNeedsExactCliReceiptAndCommittedOffsetsForEveryPartition() {
    final String group = "query-service-matching-events";
    final Map<Integer, Long> expected = IntStream.range(0, 5).boxed()
        .collect(Collectors.toUnmodifiableMap(index -> index, index -> (long) index));
    final String report = "GROUP TOPIC PARTITION NEW-OFFSET\n"
        + IntStream.range(0, 5)
            .mapToObj(index -> group + " " + TOPIC + " " + index + " " + index)
            .collect(Collectors.joining("\n"));
    assertTrue(KubernetesQueryReplay.resetReportedAtBoundaries(
        LOCAL, group, TOPIC, report, expected));
    assertFalse(KubernetesQueryReplay.resetReportedAtBoundaries(LOCAL, group, TOPIC,
        report.substring(0, report.lastIndexOf('\n')), expected));
    assertFalse(KubernetesQueryReplay.resetReportedAtBoundaries(LOCAL, group, TOPIC,
        report.replace(TOPIC + " 3 3", TOPIC + " 3 4"), expected));
    assertFalse(KubernetesQueryReplay.resetReportedAtBoundaries(LOCAL, group, TOPIC,
        report + "\n" + group + " " + TOPIC + " 0 0", expected));
    assertFalse(
        KubernetesQueryReplay.resetReportedAtBoundaries(
            LOCAL,
            group,
            TOPIC,
            "Error: Executing consumer group command failed due to "
                + "com.fasterxml.jackson.databind.exc.MismatchedInputException: No content to map",
            expected));
  }
}
