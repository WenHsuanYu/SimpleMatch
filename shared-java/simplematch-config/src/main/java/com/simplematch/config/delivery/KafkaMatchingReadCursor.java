package com.simplematch.config.delivery;

import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.config.ConfigResource;
import org.springframework.context.event.EventListener;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.event.ConsumerStoppingEvent;
import org.springframework.kafka.listener.CommonContainerStoppingErrorHandler;
import org.springframework.kafka.listener.ConsumerAwareRebalanceListener;
import org.springframework.kafka.listener.ContainerProperties;

/**
 * Owns the ordered read-committed Matching source cursor for a record listener.
 *
 * <p>Use only for unfiltered record delivery. Assignment seeks to a durable checkpoint;
 * each listener must process records in poll order, with no forward seeks or skipped errors.
 * A caller must commit its local effects and compare-and-set the durable cursor before ACK.
 */
public final class KafkaMatchingReadCursor implements ConsumerAwareRebalanceListener {
  private static final Duration TIMEOUT = Duration.ofSeconds(15);
  private final Map<String, Object> adminProperties;
  private final String topic;
  private final Set<TopicPartition> sourcePartitions;
  private final CheckpointAccess checkpoints;
  private final Map<TopicPartition, Assignment> assignments = new HashMap<>();

  /** Pins the observed topic instance and returns exact durable next offsets, including zero. */
  @FunctionalInterface
  public interface CheckpointAccess {
    /** Rejects an existing pin for any other topic instance; never guesses a checkpoint. */
    Map<Integer, Long> pinAndLoad(String topicId, Set<Integer> partitions);
  }

  /** Creates one cursor for a single Matching-only listener factory. */
  public KafkaMatchingReadCursor(Map<String, Object> adminProperties, String topic,
      int partitionCount, CheckpointAccess checkpoints) {
    this.adminProperties = Map.copyOf(adminProperties);
    this.topic = Objects.requireNonNull(topic, "Matching source topic");
    this.checkpoints = Objects.requireNonNull(checkpoints, "durable checkpoints");
    if (topic.isBlank() || partitionCount <= 0) {
      throw new IllegalArgumentException("Invalid Matching source topology");
    }
    sourcePartitions = IntStream.range(0, partitionCount)
        .mapToObj(id -> new TopicPartition(topic, id)).collect(Collectors.toUnmodifiableSet());
  }

  /** Disables container paths which could commit or skip hidden or unprocessed positions. */
  public void configure(ConcurrentKafkaListenerContainerFactory<?, ?> factory) {
    final var properties = factory.getContainerProperties();
    properties.setConsumerRebalanceListener(this);
    properties.setAssignmentCommitOption(ContainerProperties.AssignmentCommitOption.NEVER);
    properties.setFixTxOffsets(false);
    properties.setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
    properties.setSyncCommits(true);
    properties.setAsyncAcks(false);
    properties.getKafkaConsumerProperties().setProperty(
        ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
    properties.getKafkaConsumerProperties().setProperty(
        ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
    properties.getKafkaConsumerProperties().setProperty(
        ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");
    factory.setRecordFilterStrategy(null);
    factory.setCommonErrorHandler(new CommonContainerStoppingErrorHandler());
  }

  /** Verifies retained source identity and seeks explicitly before any ordered delivery. */
  @Override
  public void onPartitionsAssigned(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
    final var pending = new Assignment(consumer, null, 0L);
    try {
      final var actual = beginVerification(consumer, partitions, pending);
      if (!actual.isEmpty()) {
        verifyAndSeek(consumer, actual, pending);
      }
    } catch (RuntimeException | Error failure) {
      invalidate(consumer);
      throw failure;
    }
  }

  private synchronized Set<TopicPartition> beginVerification(
      Consumer<?, ?> consumer, Collection<TopicPartition> reported, Assignment pending) {
    invalidate(consumer);
    reported.forEach(assignments::remove);
    // This local metadata includes retained cooperative assignments, not just new ones.
    final Set<TopicPartition> actual;
    try {
      actual = Set.copyOf(consumer.assignment());
      if (!actual.containsAll(reported)) {
        throw new IllegalStateException("Matching source assignment is unavailable");
      }
      actual.forEach(this::requirePartition);
    } catch (RuntimeException | Error failure) {
      // Unknown ownership cannot validate any previously advertised coverage.
      assignments.clear();
      throw failure;
    }
    actual.forEach(partition -> assignments.put(partition, pending));
    return actual;
  }

  private void verifyAndSeek(Consumer<?, ?> consumer, Set<TopicPartition> partitions,
      Assignment pending) {
    final Set<Integer> ids = partitions.stream().map(this::requirePartition)
        .collect(Collectors.toUnmodifiableSet());
    final Map<Integer, Long> next;
    final String topicId;
    try (var admin = Admin.create(adminProperties)) {
      topicId = verifyTopic(admin);
      requireZeroBeginnings(consumer, sourcePartitions);
      next = Map.copyOf(checkpoints.pinAndLoad(topicId, ids));
      requireRetainedOffsets(consumer, partitions, next, ids);
      if (!topicId.equals(verifyTopic(admin))) {
        throw new IllegalStateException("Matching topic instance changed during assignment");
      }
      requireZeroBeginnings(consumer, sourcePartitions);
    }
    for (var partition : partitions) {
      consumer.seek(partition, next.get(partition.partition()));
    }
    publishVerified(pending, partitions, topicId, next);
  }

  private synchronized void publishVerified(Assignment pending, Set<TopicPartition> partitions,
      String topicId, Map<Integer, Long> next) {
    if (partitions.stream().anyMatch(partition -> assignments.get(partition) != pending)) {
      throw new IllegalStateException("Matching source assignment changed during verification");
    }
    for (var partition : partitions) {
      assignments.put(partition,
          new Assignment(pending.consumer, topicId, next.get(partition.partition())));
    }
  }

  private int requirePartition(TopicPartition partition) {
    if (!sourcePartitions.contains(partition)) {
      throw new IllegalStateException("Unexpected Matching source assignment");
    }
    return partition.partition();
  }

  private String verifyTopic(Admin admin) {
    try {
      final var description = admin.describeTopics(Set.of(topic)).allTopicNames()
          .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS).get(topic);
      if (description == null || description.topicId() == null
          || Uuid.ZERO_UUID.equals(description.topicId())
          || description.partitions().size() != sourcePartitions.size()) {
        throw new IllegalStateException("Matching source topic identity or topology is invalid");
      }
      final var resource = new ConfigResource(ConfigResource.Type.TOPIC, topic);
      final var config = admin.describeConfigs(Set.of(resource)).all()
          .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS).get(resource);
      if (!"delete".equals(config.get("cleanup.policy").value())) {
        throw new IllegalStateException("Matching source requires delete-only Kafka history");
      }
      return description.topicId().toString();
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("Interrupted Matching source identity proof", interrupted);
    } catch (ExecutionException | TimeoutException unavailable) {
      throw new IllegalStateException("Matching source identity proof is unavailable", unavailable);
    }
  }

  private static void requireZeroBeginnings(
      Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
    final var beginnings = consumer.beginningOffsets(partitions, TIMEOUT);
    for (var partition : partitions) {
      if (!Long.valueOf(0L).equals(beginnings.get(partition))) {
        throw new IllegalStateException("Retained Matching source prefix was truncated");
      }
    }
  }

  private static void requireRetainedOffsets(Consumer<?, ?> consumer,
      Collection<TopicPartition> partitions, Map<Integer, Long> next, Set<Integer> ids) {
    if (!ids.equals(next.keySet())) {
      throw new IllegalStateException("Durable Matching checkpoint assignment is incomplete");
    }
    final var ends = consumer.endOffsets(partitions, TIMEOUT);
    for (var partition : partitions) {
      final long expected = next.get(partition.partition());
      if (expected < 0 || expected > ends.getOrDefault(partition, -1L)) {
        throw new IllegalStateException("Matching source lacks durable checkpoint history");
      }
    }
  }

  /** Revocation discards local read authority without committing a new position. */
  @Override
  public void onPartitionsRevokedBeforeCommit(
      Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
    invalidate(consumer);
  }

  /** Lost ownership must discard the same in-memory cursor. */
  @Override
  public void onPartitionsLost(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
    invalidate(consumer);
  }

  /** Discards the terminating consumer's authority before the container closes it. */
  @EventListener
  public void onConsumerStopping(ConsumerStoppingEvent event) {
    invalidate(event.getConsumer());
  }

  /** Revokes every active or pending assignment owned by this consumer, never its successor. */
  @SuppressWarnings("ReferenceEquality") // Lease-like read authority belongs to this instance.
  public synchronized void invalidate(Consumer<?, ?> consumer) {
    assignments.values().removeIf(assignment -> assignment.consumer == consumer);
  }

  /** Returns one complete, current source identity and durable next-position observation. */
  public synchronized Optional<MatchingReadProgress> verifiedProgress() {
    if (!assignments.keySet().equals(sourcePartitions)) {
      return Optional.empty();
    }
    String topicId = null;
    final Map<Integer, Long> next = new HashMap<>();
    for (var partition : sourcePartitions) {
      final var assignment = assignments.get(partition);
      if (assignment == null || assignment.topicId == null
          || (topicId != null && !topicId.equals(assignment.topicId))) {
        return Optional.empty();
      }
      topicId = assignment.topicId;
      next.put(partition.partition(), assignment.next);
    }
    return Optional.of(new MatchingReadProgress(topicId, next));
  }

  /** A delivery proof is minted only for the actual verified consumer's ordered callback. */
  @SuppressWarnings("ReferenceEquality") // Equal but distinct consumers must not share authority.
  public synchronized ReadPosition positionFor(
      Consumer<?, ?> consumer, ConsumerRecord<?, ?> record) {
    final var partition = new TopicPartition(record.topic(), record.partition());
    final var assignment = assignments.get(partition);
    if (assignment == null || assignment.topicId == null || assignment.consumer != consumer
        || record.offset() < assignment.next || record.offset() == Long.MAX_VALUE) {
      throw new IllegalStateException("Matching record lacks verified ordered read authority");
    }
    return new ReadPosition(partition, assignment, record.offset());
  }

  /** Advances the local cursor only after PostgreSQL commit and successful synchronous ACK. */
  public synchronized void acknowledged(ReadPosition position) {
    final var assignment = assignments.get(position.partition);
    if (assignment != position.assignment || assignment.next != position.priorNext) {
      throw new IllegalStateException("Matching read authority changed before acknowledgment");
    }
    assignment.next = Math.addExact(position.offset, 1L);
  }

  private static final class Assignment {
    private final Consumer<?, ?> consumer;
    private final String topicId;
    private long next;

    private Assignment(Consumer<?, ?> consumer, String topicId, long next) {
      this.consumer = consumer;
      this.topicId = topicId;
      this.next = next;
    }
  }

  /** Physical offset and independently established durable predecessor cursor. */
  public static final class ReadPosition {
    private final TopicPartition partition;
    private final Assignment assignment;
    private final long offset;
    private final long priorNext;

    private ReadPosition(TopicPartition partition, Assignment assignment, long offset) {
      this.partition = partition;
      this.assignment = assignment;
      this.offset = offset;
      priorNext = assignment.next;
    }

    /** Returns the Kafka topic instance pinned during assignment. */
    public String topicId() {
      return assignment.topicId;
    }

    /** Returns the assigned partition. */
    public int partition() {
      return partition.partition();
    }

    /** Returns the actual visible record's physical offset. */
    public long offset() {
      return offset;
    }

    /** Returns the prior durable next offset, independent of this record's position. */
    public long priorNext() {
      return priorNext;
    }
  }
}
