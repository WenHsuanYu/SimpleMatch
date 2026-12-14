package com.simplematch.quickfixgateway.operations.live;

import com.simplematch.marketreference.MatchingTopologyProfile;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;

/** Kafka Admin adapter for required topology, end offsets, and durable group progress. */
public final class AdminKafkaAdmissionClient implements KafkaAdmissionClient {
  private final Admin admin;
  private final MatchingTopologyProfile profile;
  private final String commandsTopic;
  private final String eventsTopic;
  private final Duration timeout;
  private final Clock clock;

  /** Creates the bounded Kafka control-plane adapter. */
  public AdminKafkaAdmissionClient(
      Admin admin,
      String commandsTopic,
      String eventsTopic,
      Duration timeout,
      Clock clock,
      MatchingTopologyProfile profile) {
    this.admin = Objects.requireNonNull(admin, "admin");
    this.profile = Objects.requireNonNull(profile, "profile");
    this.commandsTopic = required(commandsTopic, "commandsTopic");
    this.eventsTopic = required(eventsTopic, "eventsTopic");
    this.timeout = Objects.requireNonNull(timeout, "timeout");
    this.clock = Objects.requireNonNull(clock, "clock");
  }

  @Override
  public KafkaAdmissionSnapshot observe() {
    final long deadlineNanos = System.nanoTime() + timeout.toNanos();
    final KafkaAdmissionSnapshot initial = observeOnce(deadlineNanos);
    if (!hasCrossedOffsets(initial)) {
      return initial;
    }
    final KafkaAdmissionSnapshot rechecked = observeOnce(deadlineNanos);
    if (!initial.commandTopicId().equals(rechecked.commandTopicId())
        || !initial.eventsTopicId().equals(rechecked.eventsTopicId())) {
      throw new IllegalStateException("Kafka topic generation changed during offset recheck");
    }
    if (initial.commandPartitionCount() != rechecked.commandPartitionCount()
        || initial.eventPartitionCount() != rechecked.eventPartitionCount()) {
      throw new IllegalStateException("Kafka topic topology changed during offset recheck");
    }
    // The recheck is part of the same non-atomic sampling operation. Its earliest
    // source boundary is the first request, not the start of its last retry.
    return new KafkaAdmissionSnapshot(
        rechecked.commandPartitionCount(), rechecked.eventPartitionCount(),
        rechecked.commandEndOffsets(), rechecked.matchingCommittedOffsets(),
        rechecked.observedAt(), rechecked.commandTopicId(), rechecked.eventsTopicId(),
        initial.startedAt());
  }

  private static boolean hasCrossedOffsets(KafkaAdmissionSnapshot snapshot) {
    return snapshot.matchingCommittedOffsets().entrySet().stream()
        .anyMatch(group -> group.getValue()
            > snapshot.commandEndOffsets().getOrDefault(group.getKey(), -1L));
  }

  private KafkaAdmissionSnapshot observeOnce(long deadlineNanos) {
    final Instant startedAt = clock.instant();
    try {
      // Pin both topic generations before issuing independently sampled offset requests.
      final Map<String, TopicDescription> descriptions =
          await(admin.describeTopics(List.of(commandsTopic, eventsTopic)).allTopicNames(),
              deadlineNanos);
      final TopicDescription commands = requiredDescription(descriptions, commandsTopic);
      final TopicDescription events = requiredDescription(descriptions, eventsTopic);
      final Map<TopicPartition, OffsetSpec> endOffsetRequest = new HashMap<>();
      for (int partition = 0; partition < profile.partitionCount(); partition++) {
        endOffsetRequest.put(new TopicPartition(commandsTopic, partition), OffsetSpec.latest());
      }
      final KafkaFuture<Map<TopicPartition, ListOffsetsResultInfo>> endOffsetsPending =
          admin.listOffsets(endOffsetRequest, new ListOffsetsOptions(IsolationLevel.READ_COMMITTED))
              .all();
      final Map<Integer, KafkaFuture<Map<TopicPartition, OffsetAndMetadata>>> matchingPending =
          matchingCommitsPending();
      final Map<TopicPartition, ListOffsetsResultInfo> endOffsets =
          await(endOffsetsPending, deadlineNanos);
      final Map<Integer, Long> commandEnds = endOffsets(commandsTopic, commands, endOffsets);
      final Map<Integer, Long> committedNext =
          matchingCommittedOffsets(matchingPending, deadlineNanos);
      // Admin end and group commits are not atomic. Reject a topic recreated between the
      // two descriptions even when the positions happen to be numerically identical.
      final Map<String, TopicDescription> after =
          await(admin.describeTopics(List.of(commandsTopic, eventsTopic)).allTopicNames(),
              deadlineNanos);
      final TopicDescription commandsAfter = requiredDescription(after, commandsTopic);
      final TopicDescription eventsAfter = requiredDescription(after, eventsTopic);
      if (!requiredTopicId(commands).equals(
          requiredTopicId(commandsAfter))
          || !requiredTopicId(events).equals(
              requiredTopicId(eventsAfter))) {
        throw new IllegalStateException("Kafka topic generation changed during offset sample");
      }
      if (commands.partitions().size() != commandsAfter.partitions().size()
          || events.partitions().size() != eventsAfter.partitions().size()) {
        throw new IllegalStateException("Kafka topic topology changed during offset sample");
      }
      return new KafkaAdmissionSnapshot(
          commands.partitions().size(),
          events.partitions().size(),
          commandEnds,
          committedNext,
          clock.instant(),
          requiredTopicId(commands),
          requiredTopicId(events),
          startedAt);
    } catch (InterruptedException failure) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("Kafka admission observation was interrupted", failure);
    } catch (ExecutionException | TimeoutException failure) {
      throw new IllegalStateException("Kafka admission observation is unavailable", failure);
    }
  }

  private Map<Integer, KafkaFuture<Map<TopicPartition, OffsetAndMetadata>>>
      matchingCommitsPending() {
    final Map<Integer, KafkaFuture<Map<TopicPartition, OffsetAndMetadata>>> pending =
        new HashMap<>();
    for (int partition = 0; partition < profile.partitionCount(); partition++) {
      pending.put(
          partition,
          admin.listConsumerGroupOffsets("matching-partition-consumer-" + partition)
              .partitionsToOffsetAndMetadata());
    }
    return pending;
  }

  private Map<Integer, Long> matchingCommittedOffsets(
      Map<Integer, KafkaFuture<Map<TopicPartition, OffsetAndMetadata>>> pending,
      long deadlineNanos)
      throws InterruptedException, ExecutionException, TimeoutException {
    final Map<Integer, Long> normalized = new HashMap<>();
    for (Map.Entry<Integer, KafkaFuture<Map<TopicPartition, OffsetAndMetadata>>> group
        : pending.entrySet()) {
      final int partition = group.getKey();
      final Map<Integer, Long> offsets = committedOffsets(
          await(group.getValue(), deadlineNanos), commandsTopic);
      if (offsets.keySet().stream().anyMatch(observedPartition -> observedPartition != partition)) {
        throw new IllegalStateException(
            "Matching consumer group committed an unexpected partition. expected=" + partition);
      }
      final Long offset = offsets.get(partition);
      if (offset != null) {
        normalized.put(partition, offset);
      }
    }
    return Map.copyOf(normalized);
  }

  private static <T> T await(KafkaFuture<T> future, long deadlineNanos)
      throws InterruptedException, ExecutionException, TimeoutException {
    final long remainingNanos = deadlineNanos - System.nanoTime();
    if (remainingNanos <= 0) {
      throw new TimeoutException("Kafka admission observation exceeded its shared deadline");
    }
    return future.get(remainingNanos, TimeUnit.NANOSECONDS);
  }

  private Map<Integer, Long> endOffsets(
      String topic,
      TopicDescription description,
      Map<TopicPartition, ListOffsetsResultInfo> offsets) {
    final Map<Integer, Long> normalized = new HashMap<>();
    offsets.forEach(
        (partition, result) -> {
          if (!partition.topic().equals(topic)) {
            return;
          }
          if (result.offset() < 0) {
            throw new IllegalStateException("Kafka end offset is negative: " + partition);
          }
          requireProfilePartition(partition.partition());
          normalized.put(partition.partition(), result.offset());
        });
    if (normalized.size() != description.partitions().size()) {
      throw new IllegalStateException(
          "Kafka end-offset count does not match the partition count for " + topic);
    }
    return Map.copyOf(normalized);
  }

  private Map<Integer, Long> committedOffsets(
      Map<TopicPartition, OffsetAndMetadata> offsets, String requiredTopic) {
    final Map<Integer, Long> normalized = new HashMap<>();
    offsets.forEach(
        (partition, offset) -> {
          if (!partition.topic().equals(requiredTopic)) {
            return;
          }
          if (offset.offset() < 0) {
            throw new IllegalStateException("Kafka committed offset is negative: " + partition);
          }
          requireProfilePartition(partition.partition());
          normalized.put(partition.partition(), offset.offset());
        });
    return Map.copyOf(normalized);
  }

  private static TopicDescription requiredDescription(
      Map<String, TopicDescription> descriptions, String topic) {
    final TopicDescription description = descriptions.get(topic);
    if (description == null || description.partitions().isEmpty()) {
      throw new IllegalStateException("Kafka topic description is missing or empty: " + topic);
    }
    return description;
  }

  private static String requiredTopicId(TopicDescription description) {
    final Uuid topicId = description.topicId();
    if (topicId == null || Uuid.ZERO_UUID.equals(topicId)) {
      throw new IllegalStateException("Kafka topic generation is not verified: "
          + description.name());
    }
    return topicId.toString();
  }

  private void requireProfilePartition(int partition) {
    if (partition < 0 || partition >= profile.partitionCount()) {
      throw new IllegalStateException(
          "Kafka partition is outside the " + profile + " topology. partition=" + partition);
    }
  }

  private static String required(String value, String name) {
    if (value == null || value.isBlank()) {
      throw new IllegalArgumentException(name + " must not be blank");
    }
    return value;
  }
}
