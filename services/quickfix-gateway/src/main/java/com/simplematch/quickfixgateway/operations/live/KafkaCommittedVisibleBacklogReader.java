package com.simplematch.quickfixgateway.operations.live;

import com.simplematch.config.delivery.CriticalConsumerOperationalStatus;
import com.simplematch.quickfixgateway.operations.CriticalConsumer;
import com.simplematch.quickfixgateway.operations.ObservationCollectionFailureException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Independently traverses committed-visible event history from durable service cursors using a
 * persistent read-only {@link KafkaConsumer} isolated behind a single-thread monitor.
 */
public final class KafkaCommittedVisibleBacklogReader implements AutoCloseable {
  private static final Logger LOGGER =
      LoggerFactory.getLogger(KafkaCommittedVisibleBacklogReader.class);
  private final Object consumerLock = new Object();
  private final Admin admin;
  private final Map<String, Object> consumerProperties;
  private final String topic;
  private final List<TopicPartition> partitions;
  private final Duration timeout;
  private final AtomicBoolean scanning = new AtomicBoolean();
  private KafkaConsumer<byte[], byte[]> persistentConsumer;
  private String pinnedTopicId;

  /** Creates a bounded, read-only Kafka observer without a consumer group or source commits. */
  public KafkaCommittedVisibleBacklogReader(
      Admin admin,
      Map<String, Object> consumerProperties,
      TopicTarget target,
      Duration timeout) {
    this.admin = Objects.requireNonNull(admin, "admin");
    Objects.requireNonNull(target, "target");
    this.topic = target.topic();
    this.partitions = new ArrayList<>(target.partitionCount());
    for (int partition = 0; partition < target.partitionCount(); partition++) {
      partitions.add(new TopicPartition(topic, partition));
    }
    this.timeout = Objects.requireNonNull(timeout, "timeout");
    if (timeout.isZero() || timeout.isNegative() || timeout.compareTo(Duration.ofMinutes(1)) > 0) {
      throw new IllegalArgumentException("Visible history timeout must be positive and bounded");
    }
    final Map<String, Object> properties = new HashMap<>(consumerProperties);
    properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
    properties.remove(ConsumerConfig.GROUP_ID_CONFIG);
    properties.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
    properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");
    properties.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 256);
    properties.put(ConsumerConfig.CLIENT_ID_CONFIG, "quickfix-gateway-visible-backlog");
    this.consumerProperties = Map.copyOf(properties);
  }

  /** Names the Kafka event topic and expected fixed partition count to scan. */
  public record TopicTarget(String topic, int partitionCount) {
    /** Rejects blank topic names or nonpositive partition counts. */
    public TopicTarget {
      if (topic == null || topic.isBlank() || partitionCount <= 0) {
        throw new IllegalArgumentException(
            "Matching event topic and partition count are required");
      }
    }
  }

  /** Returns the next visible business position, not the physical end or group commit. */
  public Map<CriticalConsumer, Map<Integer, Long>> visibleEnds(
      Map<CriticalConsumer, CriticalConsumerOperationalStatus> statuses) {
    if (!scanning.compareAndSet(false, true)) {
      throw new IllegalStateException("Matching committed-visible scan already running");
    }
    try {
      synchronized (consumerLock) {
        return scan(statuses);
      }
    } finally {
      scanning.set(false);
    }
  }

  private Map<CriticalConsumer, Map<Integer, Long>> scan(
      Map<CriticalConsumer, CriticalConsumerOperationalStatus> statuses) {
    final long deadline = System.nanoTime() + timeout.toNanos();
    final String topicId = requireTopic(deadline);
    final var nexts = checkedDurableNext(statuses, topicId);
    final KafkaConsumer<byte[], byte[]> consumer = consumerForTopic(topicId);
    try {
      requireRetainedPrefix(consumer, deadline);
      final var ends = consumer.endOffsets(partitions, remaining(deadline));
      final EnumMap<CriticalConsumer, Map<Integer, Long>> visible =
          new EnumMap<>(CriticalConsumer.class);
      nexts.forEach((component, next) -> visible.put(component, new HashMap<>(next)));
      for (TopicPartition partition : partitions) {
        final long end = requiredEnd(ends, partition);
        final long earliest = nexts.values().stream()
            .mapToLong(next -> next.get(partition.partition())).min().orElseThrow();
        if (earliest > end || nexts.values().stream()
            .anyMatch(next -> next.get(partition.partition()) > end)) {
          throw new IllegalStateException("Durable Matching cursor exceeds committed-visible end");
        }
        consumer.seek(partition, earliest);
      }
      while (!traversed(consumer, ends, deadline)) {
        for (ConsumerRecord<byte[], byte[]> record : consumer.poll(pollTime(deadline))) {
          final TopicPartition partition = new TopicPartition(record.topic(), record.partition());
          final Long end = ends.get(partition);
          if (end == null) {
            throw new IllegalStateException("Matching observer received unexpected partition");
          }
          if (record.offset() < end) {
            captureVisible(nexts, visible, record);
          }
        }
      }
      if (!topicId.equals(requireTopic(deadline))) {
        resetConsumer(closeBudget(deadline));
        throw new ObservationCollectionFailureException(
            "DAILY_RESET_INCOMPLETE", "Matching source topic identity changed during scan");
      }
      requireRetainedPrefix(consumer, deadline);
      visible.replaceAll((component, values) -> Map.copyOf(values));
      return Map.copyOf(visible);
    } catch (RuntimeException | Error failure) {
      resetConsumer(closeBudget(deadline), failure);
      throw failure;
    }
  }

  private KafkaConsumer<byte[], byte[]> consumerForTopic(String topicId) {
    if (persistentConsumer != null && topicId.equals(pinnedTopicId)) {
      return persistentConsumer;
    }
    resetConsumer(timeout);
    final var consumer = new KafkaConsumer<byte[], byte[]>(consumerProperties,
        new ByteArrayDeserializer(), new ByteArrayDeserializer());
    try {
      consumer.assign(partitions);
    } catch (RuntimeException | Error failure) {
      try {
        consumer.close(CloseOptions.timeout(timeout));
      } catch (RuntimeException closeFailure) {
        failure.addSuppressed(closeFailure);
      }
      throw failure;
    }
    persistentConsumer = consumer;
    pinnedTopicId = topicId;
    return consumer;
  }

  private void resetConsumer(Duration closeTimeout) {
    resetConsumer(closeTimeout, null);
  }

  private void resetConsumer(Duration closeTimeout, Throwable cause) {
    final KafkaConsumer<byte[], byte[]> existing = persistentConsumer;
    persistentConsumer = null;
    pinnedTopicId = null;
    if (existing == null) {
      return;
    }
    try {
      existing.close(CloseOptions.timeout(closeTimeout));
    } catch (RuntimeException closeFailure) {
      if (cause != null) {
        cause.addSuppressed(closeFailure);
      } else {
        LOGGER.warn("Failed to close persistent visible-backlog Kafka consumer", closeFailure);
      }
    }
  }

  @Override
  public void close() {
    synchronized (consumerLock) {
      resetConsumer(timeout);
    }
  }

  private static Duration closeBudget(long deadline) {
    return Duration.ofNanos(Math.max(0L, deadline - System.nanoTime()));
  }

  private void requireRetainedPrefix(KafkaConsumer<byte[], byte[]> consumer, long deadline) {
    final var beginnings = consumer.beginningOffsets(partitions, remaining(deadline));
    if (partitions.stream().anyMatch(p -> !Long.valueOf(0).equals(beginnings.get(p)))) {
      LOGGER.error(
          "Daily session reset incomplete or Kafka prefix truncated: topic={} beginnings={}",
          topic,
          beginnings);
      throw new ObservationCollectionFailureException(
          "KAFKA_PREFIX_TRUNCATED", "Matching visible history has a truncated prefix");
    }
  }

  private Map<CriticalConsumer, Map<Integer, Long>> checkedDurableNext(
      Map<CriticalConsumer, CriticalConsumerOperationalStatus> statuses, String topicId) {
    final EnumMap<CriticalConsumer, Map<Integer, Long>> nexts =
        new EnumMap<>(CriticalConsumer.class);
    if (statuses.size() != CriticalConsumer.values().length) {
      throw new IllegalStateException("Missing critical consumer source status");
    }
    for (CriticalConsumer component : CriticalConsumer.values()) {
      final var status = Objects.requireNonNull(statuses.get(component), "critical status");
      if (!topicId.equals(status.sourceTopicId())) {
        throw new ObservationCollectionFailureException(
            "DAILY_RESET_INCOMPLETE", "Critical consumer source topic identity mismatch");
      }
      final Map<Integer, Long> next = new HashMap<>();
      if (status.committedOffsets().keySet().stream()
          .anyMatch(partition -> partition < 0 || partition >= partitions.size())) {
        throw new IllegalStateException("Critical source checkpoint partition is out of range");
      }
      for (TopicPartition partition : partitions) {
        final long value = status.committedOffsets().getOrDefault(partition.partition(), 0L);
        if (value < 0) {
          throw new IllegalStateException("Critical source checkpoint is negative");
        }
        next.put(partition.partition(), value);
      }
      nexts.put(component, Map.copyOf(next));
    }
    return nexts;
  }

  private void captureVisible(Map<CriticalConsumer, Map<Integer, Long>> nexts,
      Map<CriticalConsumer, Map<Integer, Long>> visible, ConsumerRecord<byte[], byte[]> record) {
    for (CriticalConsumer component : CriticalConsumer.values()) {
      final long next = nexts.get(component).get(record.partition());
      if (record.offset() >= next && visible.get(component).get(record.partition()) == next) {
        visible.get(component).put(record.partition(), Math.addExact(record.offset(), 1L));
      }
    }
  }

  private boolean traversed(KafkaConsumer<byte[], byte[]> consumer,
      Map<TopicPartition, Long> ends, long deadline) {
    for (TopicPartition partition : partitions) {
      if (consumer.position(partition, remaining(deadline)) < requiredEnd(ends, partition)) {
        return false;
      }
    }
    return true;
  }

  private static long requiredEnd(Map<TopicPartition, Long> ends, TopicPartition partition) {
    final Long end = ends.get(partition);
    if (end == null || end < 0) {
      throw new IllegalStateException("Committed-visible source end is unavailable");
    }
    return end;
  }

  private String requireTopic(long deadline) {
    try {
      final var description = admin.describeTopics(List.of(topic)).allTopicNames()
          .get(remaining(deadline).toMillis(), TimeUnit.MILLISECONDS).get(topic);
      if (description == null || description.partitions().size() != partitions.size()
          || description.topicId() == null || Uuid.ZERO_UUID.equals(description.topicId())) {
        throw new IllegalStateException("Matching source topic identity/topology is unavailable");
      }
      final var resource = new ConfigResource(ConfigResource.Type.TOPIC, topic);
      final var config = admin.describeConfigs(List.of(resource)).values().get(resource)
          .get(remaining(deadline).toMillis(), TimeUnit.MILLISECONDS);
      if (config == null || config.get("cleanup.policy") == null
          || !"delete".equals(config.get("cleanup.policy").value())) {
        throw new IllegalStateException("Matching visible source must be delete-only");
      }
      return description.topicId().toString();
    } catch (InterruptedException failure) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("Matching visibility observation was interrupted", failure);
    } catch (ExecutionException | TimeoutException failure) {
      throw new IllegalStateException("Matching topic observation is unavailable", failure);
    }
  }

  private Duration remaining(long deadline) {
    final long nanos = deadline - System.nanoTime();
    if (nanos <= 0) {
      throw new IllegalStateException("Matching committed-visible scan exceeded its deadline");
    }
    return Duration.ofNanos(nanos);
  }

  private Duration pollTime(long deadline) {
    final Duration left = remaining(deadline);
    return left.compareTo(Duration.ofMillis(100)) < 0 ? left : Duration.ofMillis(100);
  }
}
