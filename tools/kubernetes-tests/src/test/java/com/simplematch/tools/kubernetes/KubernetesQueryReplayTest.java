package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertFalse;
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
  void accountConsumerMustCommitAllExactOffsetsWithZeroLag() {
    final String account = "account.lifecycle";
    final Map<Integer, Long> expected = IntStream.range(0, 5).boxed()
        .collect(Collectors.toUnmodifiableMap(index -> index, index -> (long) index + 5));
    final String rows = IntStream.range(0, 5)
        .mapToObj(partition -> "query-service-account-lifecycle " + account + " " + partition
            + " " + (partition + 5) + " " + (partition + 5) + " 0 - - -")
        .collect(Collectors.joining("\n"));
    assertTrue(KubernetesQueryReplay.accountGroupAtBoundary(LOCAL, rows, expected, true));
    final String pending = rows.replace(account + " 3 8 8 0", account + " 3 8 9 1");
    assertTrue(KubernetesQueryReplay.accountGroupAtBoundary(LOCAL, pending, expected, false));
    assertFalse(KubernetesQueryReplay.accountGroupAtBoundary(LOCAL, pending, expected, true));
    assertFalse(KubernetesQueryReplay.accountGroupAtBoundary(LOCAL,
        rows.replace(account + " 0 5 5 0", account + " 0 4 5 1"), expected, false));
    assertFalse(KubernetesQueryReplay.accountGroupAtBoundary(LOCAL,
        rows.substring(0, rows.lastIndexOf('\n')), expected, true));
    assertFalse(KubernetesQueryReplay.accountGroupAtBoundary(LOCAL,
        rows + "\n" + rows.lines().findFirst().orElseThrow(), expected, false));
    assertFalse(KubernetesQueryReplay.accountGroupAtBoundary(LOCAL,
        rows.replace(account + " 4 9 9 0", account + " 5 9 9 0"), expected, false));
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
}
