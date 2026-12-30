package com.simplematch.quickfixgateway.operations.live;

import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.quickfixgateway.operations.KafkaStatus;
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
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsOptions;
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
      Admin admin, ExpectedTopics topics, Duration timeout, Clock clock) {
    this.admin = Objects.requireNonNull(admin, "admin");
    Objects.requireNonNull(topics, "topics");
    this.profile = topics.profile();
    this.commandsTopic = topics.commandsTopic();
    this.eventsTopic = topics.eventsTopic();
    this.timeout = Objects.requireNonNull(timeout, "timeout");
    this.clock = Objects.requireNonNull(clock, "clock");
  }

  /** Immutable expected Kafka command/event topics and Matching topology profile. */
  public record ExpectedTopics(
      String commandsTopic, String eventsTopic, MatchingTopologyProfile profile) {
    /** Rejects blank topic names or missing topology profile. */
    public ExpectedTopics {
      commandsTopic = required(commandsTopic, "commandsTopic");
      eventsTopic = required(eventsTopic, "eventsTopic");
      Objects.requireNonNull(profile, "profile");
    }
  }

  @Override
  public KafkaAdmissionSnapshot observeBacklog() {
    final long deadlineNanos = System.nanoTime() + timeout.toNanos();
    final KafkaAdmissionSnapshot initial = observeOnce(deadlineNanos);
    if (!hasCrossedOffsets(initial)) {
      return initial;
    }
    final KafkaAdmissionSnapshot rechecked = observeOnce(deadlineNanos);
    if (!initial.topology().commandTopicId().equals(rechecked.topology().commandTopicId())
        || !initial.topology().eventTopicId().equals(rechecked.topology().eventTopicId())) {
      throw new IllegalStateException("Kafka topic generation changed during offset recheck");
    }
    if (initial.topology().commandPartitionCount() != rechecked.topology().commandPartitionCount()
        || initial.topology().eventPartitionCount() != rechecked.topology().eventPartitionCount()) {
      throw new IllegalStateException("Kafka topic topology changed during offset recheck");
    }
    // The recheck is part of the same non-atomic sampling operation. Its earliest
    // source boundary is the first request, not the start of its last retry.
    return new KafkaAdmissionSnapshot(
        rechecked.topology(), rechecked.offsets(), initial.startedAt(), rechecked.observedAt());
  }

  private static boolean hasCrossedOffsets(KafkaAdmissionSnapshot snapshot) {
    return snapshot.offsets().matchingCommittedOffsets().entrySet().stream()
        .anyMatch(group -> group.getValue()
            > snapshot.offsets().commandEndOffsets().getOrDefault(group.getKey(), -1L));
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
      final var matchingPending = admin.listConsumerGroupOffsets("matching-partition-consumer",
          new ListConsumerGroupOffsetsOptions().requireStable(true))
          .partitionsToOffsetAndMetadata();
      final Map<TopicPartition, ListOffsetsResultInfo> endOffsets =
          await(endOffsetsPending, deadlineNanos);
      final Map<Integer, Long> commandEnds = endOffsets(commandsTopic, commands, endOffsets);
      final Map<Integer, Long> committedNext =
          committedOffsets(await(matchingPending, deadlineNanos));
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
          new KafkaStatus.TopicTopology(
              commands.partitions().size(),
              events.partitions().size(),
              requiredTopicId(commands),
              requiredTopicId(events)),
          new KafkaAdmissionSnapshot.Offsets(commandEnds, committedNext),
          startedAt,
          clock.instant());
    } catch (InterruptedException failure) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("Kafka admission observation was interrupted", failure);
    } catch (ExecutionException | TimeoutException failure) {
      throw new IllegalStateException("Kafka admission observation is unavailable", failure);
    }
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
      Map<TopicPartition, OffsetAndMetadata> offsets) {
    final Map<Integer, Long> normalized = new HashMap<>();
    offsets.forEach(
        (partition, offset) -> {
          if (!partition.topic().equals(commandsTopic)) {
            throw new IllegalStateException("Matching group committed an unexpected topic: "
                + partition);
          }
          if (offset == null) {
            throw new IllegalStateException("Matching committed offset is missing: " + partition);
          }
          if (offset.offset() < 0) {
            throw new IllegalStateException("Kafka committed offset is negative: " + partition);
          }
          requireProfilePartition(partition.partition());
          normalized.put(partition.partition(), offset.offset());
        });
    if (normalized.size() != profile.partitionCount()) {
      throw new IllegalStateException("Matching committed partition set is incomplete");
    }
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
