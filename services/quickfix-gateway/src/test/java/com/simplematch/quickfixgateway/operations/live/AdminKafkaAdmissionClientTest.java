package com.simplematch.quickfixgateway.operations.live;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.simplematch.marketreference.MatchingTopologyProfile;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsResult;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.Uuid;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class AdminKafkaAdmissionClientTest {
  private static final String COMMANDS = "matching.commands";
  private static final String EVENTS = "matching.events";
  private static final Instant NOW = Instant.parse("2026-10-05T01:00:00Z");
  private final Admin admin = mock(Admin.class);
  private final Map<String, Map<TopicPartition, OffsetAndMetadata>> groupOffsets = new HashMap<>();
  private long commandEndOffset = 100;
  private Long followUpCommandEndOffset;
  private final AtomicInteger endOffsetRequests = new AtomicInteger();
  private final AtomicInteger topicDescriptionsRead = new AtomicInteger();
  private int replaceTopicAfterDescription = Integer.MAX_VALUE;
  private int expandTopicAfterDescription = Integer.MAX_VALUE;
  private String expandedTopic = COMMANDS;
  private MatchingTopologyProfile profile = MatchingTopologyProfile.LOCAL_5_400;

  @BeforeEach
  void configureKafkaResponses() {
    final DescribeTopicsResult descriptions = mock(DescribeTopicsResult.class);
    when(admin.describeTopics(anyCollection())).thenReturn(descriptions);
    when(descriptions.allTopicNames()).thenAnswer(invocation -> {
      final boolean replaced = topicDescriptionsRead.incrementAndGet()
          > replaceTopicAfterDescription;
      return KafkaFuture.completedFuture(
          Map.of(COMMANDS, topic(COMMANDS, replaced), EVENTS, topic(EVENTS, replaced)));
    });
    when(admin.listOffsets(anyMap(), any(ListOffsetsOptions.class))).thenAnswer(invocation -> {
      final Map<TopicPartition, OffsetSpec> request = invocation.getArgument(0);
      final Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> offsets = new HashMap<>();
      final long commandsEnd = endOffsetRequests.incrementAndGet() > 1
          && followUpCommandEndOffset != null ? followUpCommandEndOffset : commandEndOffset;
      request.keySet().forEach(partition -> offsets.put(partition,
          new ListOffsetsResult.ListOffsetsResultInfo(
              partition.topic().equals(COMMANDS) ? commandsEnd : 100,
              -1, Optional.empty())));
      final ListOffsetsResult result = mock(ListOffsetsResult.class);
      when(result.all()).thenReturn(KafkaFuture.completedFuture(offsets));
      return result;
    });
    for (int partition = 0; partition < profile.partitionCount(); partition++) {
      groupOffsets.put("matching-partition-consumer-" + partition, Map.of(
          new TopicPartition(COMMANDS, partition), new OffsetAndMetadata(partition + 1),
          new TopicPartition(EVENTS, partition), new OffsetAndMetadata(999)));
    }
    when(admin.listConsumerGroupOffsets(anyString())).thenAnswer(invocation -> {
      final String group = invocation.getArgument(0);
      final ListConsumerGroupOffsetsResult result = mock(ListConsumerGroupOffsetsResult.class);
      when(result.partitionsToOffsetAndMetadata()).thenReturn(
          KafkaFuture.completedFuture(groupOffsets.getOrDefault(group, Map.of())));
      return result;
    });
  }

  @Test
  void localProfileReadsExactlyFiveOwnerGroupsAndMatchingTopics() {
    profile = MatchingTopologyProfile.LOCAL_5_400;

    final KafkaAdmissionSnapshot snapshot = client().observe();

    assertThat(snapshot.commandPartitionCount()).isEqualTo(5);
    assertThat(snapshot.eventPartitionCount()).isEqualTo(5);
    assertThat(snapshot.commandEndOffsets()).hasSize(5).containsKey(4).doesNotContainKey(5);
    assertThat(snapshot.matchingCommittedOffsets()).hasSize(5).containsEntry(4, 5L);
    verify(admin, never()).listConsumerGroupOffsets("matching-partition-consumer-5");
    verify(admin, never()).listConsumerGroupOffsets("account");
    verify(admin, never()).listConsumerGroupOffsets("persistence");
    verify(admin, never()).listConsumerGroupOffsets("quickfix");
  }

  @Test
  void readsMatchingCommandCommitsWithoutConsultingCriticalConsumerGroups() {
    final KafkaAdmissionSnapshot snapshot = client().observe();

    assertThat(snapshot.matchingCommittedOffsets()).hasSize(5).containsEntry(0, 1L)
        .containsEntry(4, 5L);
    assertThat(snapshot.observedAt()).isEqualTo(NOW);
    verify(admin, never()).listConsumerGroupOffsets("account");
  }

  @Test
  void readsCommittedVisibleEndRatherThanUncommittedHighWatermark() {
    client().observe();

    verify(admin).listOffsets(anyMap(),
        argThat((ListOffsetsOptions options) ->
            options.isolationLevel() == IsolationLevel.READ_COMMITTED));
  }

  @Test
  void crossedOffsetSamplesAreRecheckedBeforeReportingTheDurableBoundary() {
    commandEndOffset = 500;
    followUpCommandEndOffset = 501L;
    groupOffsets.put("matching-partition-consumer-0",
        Map.of(new TopicPartition(COMMANDS, 0), new OffsetAndMetadata(501L)));

    final KafkaAdmissionSnapshot verified = client().observe();

    assertThat(verified.commandEndOffsets()).containsEntry(0, 501L);
    assertThat(verified.matchingCommittedOffsets()).containsEntry(0, 501L);
    verify(admin, times(2)).listOffsets(anyMap(), any(ListOffsetsOptions.class));
  }

  @Test
  void recheckedKafkaSnapshotKeepsTheEarliestSourceSamplingTime() {
    commandEndOffset = 500;
    followUpCommandEndOffset = 501L;
    groupOffsets.put("matching-partition-consumer-0",
        Map.of(new TopicPartition(COMMANDS, 0), new OffsetAndMetadata(501L)));
    final var now = new AtomicReference<>(NOW);
    final Clock clock = mock(Clock.class);
    when(clock.instant()).thenAnswer(ignored -> now.get());
    when(admin.listOffsets(anyMap(), any(ListOffsetsOptions.class))).thenAnswer(invocation -> {
      final int index = endOffsetRequests.incrementAndGet();
      if (index == 2) {
        now.set(NOW.plusSeconds(7));
      }
      final Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> offsets = new HashMap<>();
      final Map<TopicPartition, OffsetSpec> requested = invocation.getArgument(0);
      requested.keySet().forEach(partition -> offsets.put(partition,
          new ListOffsetsResult.ListOffsetsResultInfo(index == 1 ? 500L : 501L,
              -1, Optional.empty())));
      final ListOffsetsResult result = mock(ListOffsetsResult.class);
      when(result.all()).thenReturn(KafkaFuture.completedFuture(offsets));
      return result;
    });

    final KafkaAdmissionSnapshot observed =
        new AdminKafkaAdmissionClient(admin, COMMANDS, EVENTS,
            Duration.ofSeconds(1), clock, profile).observe();

    assertThat(observed.startedAt()).isEqualTo(NOW);
    assertThat(observed.observedAt()).isEqualTo(NOW.plusSeconds(7));
    assertThat(observed.commandEndOffsets()).containsEntry(0, 501L);
  }

  @Test
  void unresolvedCrossedOffsetNeverBecomesAnUnverifiedHealthySnapshot() {
    commandEndOffset = 500;
    groupOffsets.put("matching-partition-consumer-0",
        Map.of(new TopicPartition(COMMANDS, 0), new OffsetAndMetadata(501L)));

    final KafkaAdmissionSnapshot unresolved = client().observe();

    assertThat(unresolved.commandEndOffsets()).containsEntry(0, 500L);
    assertThat(unresolved.matchingCommittedOffsets()).containsEntry(0, 501L);
    verify(admin, times(2)).listOffsets(anyMap(), any(ListOffsetsOptions.class));
  }

  @Test
  void recheckRejectsRecreatedKafkaTopicsEvenWhenOffsetsAppearConsistent() {
    commandEndOffset = 500;
    followUpCommandEndOffset = 501L;
    replaceTopicAfterDescription = 2;
    groupOffsets.put("matching-partition-consumer-0",
        Map.of(new TopicPartition(COMMANDS, 0), new OffsetAndMetadata(501L)));

    assertThatThrownBy(() -> client().observe())
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Kafka topic generation changed during offset recheck");
    verify(admin, times(2)).listOffsets(anyMap(), any(ListOffsetsOptions.class));
  }

  @Test
  void topicRecreatedDuringAnOtherwiseConsistentOffsetSampleFailsClosed() {
    replaceTopicAfterDescription = 1;

    assertThatThrownBy(() -> client().observe())
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Kafka topic generation changed during offset sample");
    verify(admin, times(1)).listOffsets(anyMap(), any(ListOffsetsOptions.class));
  }

  @ParameterizedTest
  @ValueSource(strings = {COMMANDS, EVENTS})
  void unchangedTopicIdCannotHidePartitionExpansionDuringSampling(String topic) {
    expandTopicAfterDescription = 1;
    expandedTopic = topic;

    assertThatThrownBy(() -> client().observe())
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Kafka topic topology changed during offset sample");
    verify(admin, times(1)).listOffsets(anyMap(), any(ListOffsetsOptions.class));
  }

  @Test
  void unchangedEventTopicIdCannotHidePartitionExpansionBetweenCrossedOffsetSamples() {
    commandEndOffset = 500;
    followUpCommandEndOffset = 501L;
    groupOffsets.put("matching-partition-consumer-0",
        Map.of(new TopicPartition(COMMANDS, 0), new OffsetAndMetadata(501L)));
    expandedTopic = EVENTS;
    expandTopicAfterDescription = 2;

    assertThatThrownBy(() -> client().observe())
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Kafka topic topology changed during offset recheck");
    verify(admin, times(2)).listOffsets(anyMap(), any(ListOffsetsOptions.class));
  }

  @Test
  void missingMatchingCommitIsNotInventedByTheKafkaAdapter() {
    groupOffsets.remove("matching-partition-consumer-0");

    assertThat(client().observe().matchingCommittedOffsets()).doesNotContainKey(0);
  }

  @Test
  void matchingGroupCannotSupplyAnotherPartitionsCommit() {
    groupOffsets.put("matching-partition-consumer-0",
        Map.of(new TopicPartition(COMMANDS, 1), new OffsetAndMetadata(3)));

    assertThatThrownBy(() -> client().observe()).isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("committed an unexpected partition");
  }

  @Test
  void negativeMatchingCommitCannotBecomeMissingProgressEvenForAnEmptyLog() {
    commandEndOffset = 0;
    final OffsetAndMetadata invalidCommit = mock(OffsetAndMetadata.class);
    when(invalidCommit.offset()).thenReturn(-1L);
    groupOffsets.put("matching-partition-consumer-0",
        Map.of(new TopicPartition(COMMANDS, 0), invalidCommit));

    assertThatThrownBy(() -> client().observe()).isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("committed offset is negative");
  }

  private AdminKafkaAdmissionClient client() {
    return new AdminKafkaAdmissionClient(admin, COMMANDS, EVENTS,
        Duration.ofSeconds(1), Clock.fixed(NOW, ZoneOffset.UTC), profile);
  }

  private TopicDescription topic(String name, boolean replacement) {
    final List<TopicPartitionInfo> partitions =
        IntStream.range(0, profile.partitionCount()
                + (expandedTopic.equals(name)
                    && topicDescriptionsRead.get() > expandTopicAfterDescription ? 1 : 0))
            .mapToObj(
                partition -> new TopicPartitionInfo(partition, Node.noNode(), List.of(), List.of()))
            .toList();
    return new TopicDescription(name, false, partitions, java.util.Set.of(),
        new Uuid(replacement ? 1L : 0L, COMMANDS.equals(name) ? 1L : 2L));
  }
}
