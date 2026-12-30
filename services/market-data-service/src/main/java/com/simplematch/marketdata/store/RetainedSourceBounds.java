package com.simplematch.marketdata.store;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;

/** Physical source-boundary policy shared by fresh-empty and retained-history proofs. */
final class RetainedSourceBounds {
  private RetainedSourceBounds() {}

  /** One topic's physical partitions and the offsets observed at the proof boundary. */
  record TopicBounds(List<TopicPartition> partitions, Map<TopicPartition, Long> beginnings,
      Map<TopicPartition, Long> ends) {}

  /** Paired physical boundaries for matching.commands and matching.events. */
  record SourceBounds(TopicBounds commands, TopicBounds events) {}

  /** An unresolved transaction must not be mistaken for an empty physical source. */
  static Map<TopicPartition, Long> physicalEnds(
      Admin admin, List<TopicPartition> partitions, Duration timeout) {
    final var request = partitions.stream().collect(
        Collectors.toMap(partition -> partition, ignored -> OffsetSpec.latest()));
    try {
      return admin.listOffsets(request, new ListOffsetsOptions(IsolationLevel.READ_UNCOMMITTED))
          .all().get(timeout.toMillis(), TimeUnit.MILLISECONDS).entrySet().stream()
          .collect(Collectors.toUnmodifiableMap(
              Map.Entry::getKey, entry -> entry.getValue().offset()));
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(
          "Interrupted Kafka physical boundary verification", interrupted);
    } catch (ExecutionException | TimeoutException unavailable) {
      throw new IllegalStateException("Kafka physical boundary is unavailable", unavailable);
    }
  }

  static void requireDeleteOnlyEvents(Admin admin, Duration timeout) {
    final var resource = new ConfigResource(ConfigResource.Type.TOPIC, "matching.events");
    try {
      final var config = admin.describeConfigs(List.of(resource)).all()
          .get(timeout.toMillis(), TimeUnit.MILLISECONDS).get(resource);
      if (!"delete".equals(config.get("cleanup.policy").value())) {
        throw new IllegalStateException("Retained Matching Events require delete-only history");
      }
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("Interrupted Kafka cleanup policy verification", interrupted);
    } catch (ExecutionException | TimeoutException unavailable) {
      throw new IllegalStateException("Kafka cleanup policy is unavailable", unavailable);
    }
  }

  static List<TopicPartition> physicalPartitions(
      KafkaConsumer<byte[], byte[]> consumer, String topic, int partitionCount, Duration timeout) {
    final var partitions = consumer.partitionsFor(topic, timeout);
    if (partitions == null || partitions.size() != partitionCount) {
      throw new IllegalStateException("Source topic must have selected physical partitions: "
          + topic);
    }
    final List<TopicPartition> result = new ArrayList<>(partitionCount);
    for (int partition = 0; partition < partitionCount; partition++) {
      final int expected = partition;
      if (partitions.stream().noneMatch(info -> info.partition() == expected)) {
        throw new IllegalStateException("Missing physical source partition " + expected);
      }
      result.add(new TopicPartition(topic, partition));
    }
    return List.copyOf(result);
  }

  static void requireZeroCommandBeginnings(KafkaConsumer<byte[], byte[]> consumer,
      int partitionCount, Duration timeout) {
    final var commands = physicalPartitions(consumer, "matching.commands", partitionCount, timeout);
    final var beginnings = consumer.beginningOffsets(commands, timeout);
    for (var partition : commands) {
      if (!Long.valueOf(0).equals(beginnings.get(partition))) {
        throw new IllegalStateException("Retained Open Barrier source was truncated");
      }
    }
  }

  static void requireInitial(TopicBounds commands, TopicBounds events) {
    for (var partition : commands.partitions()) {
      if (!Long.valueOf(0L).equals(commands.beginnings().get(partition))
          || commands.ends().getOrDefault(partition, 0L) < 1) {
        throw new IllegalStateException(
            "Initial matching.commands Open Barrier is missing or not fully retained");
      }
    }
    for (var partition : events.partitions()) {
      if (!Long.valueOf(0L).equals(events.beginnings().get(partition))
          || !Long.valueOf(0L).equals(events.ends().get(partition))) {
        throw new IllegalStateException(
            "Fresh source proof requires all selected retained, empty matching.events partitions");
      }
    }
  }

  static void requireHistory(TopicBounds commands, TopicBounds events) {
    for (var partition : commands.partitions()) {
      if (!Long.valueOf(0L).equals(commands.beginnings().get(partition))
          || commands.ends().getOrDefault(partition, 0L) < 1) {
        throw new IllegalStateException("Retained Matching Open Barrier has been truncated");
      }
    }
    for (var partition : events.partitions()) {
      if (!Long.valueOf(0L).equals(events.beginnings().get(partition))) {
        throw new IllegalStateException("Retained matching.events physical history is truncated");
      }
    }
  }

  static void requireStableHistory(KafkaConsumer<byte[], byte[]> consumer,
      TopicBounds commands, TopicBounds events, Duration timeout) {
    if (!commands.beginnings().equals(consumer.beginningOffsets(commands.partitions(), timeout))
        || !events.beginnings().equals(consumer.beginningOffsets(events.partitions(), timeout))) {
      throw new IllegalStateException("Retained Kafka source boundary changed during proof");
    }
  }

  static void requireStableEmpty(KafkaConsumer<byte[], byte[]> consumer,
      SourceBounds bounds, Map<TopicPartition, Long> currentEventEnds, Duration timeout) {
    final TopicBounds commands = bounds.commands();
    final TopicBounds events = bounds.events();
    if (!commands.beginnings().equals(consumer.beginningOffsets(commands.partitions(), timeout))
        || !events.beginnings().equals(consumer.beginningOffsets(events.partitions(), timeout))
        || !events.ends().equals(currentEventEnds)) {
      throw new IllegalStateException("Initial Kafka source boundary changed during proof");
    }
    final var currentCommandEnds = consumer.endOffsets(commands.partitions(), timeout);
    for (var partition : commands.partitions()) {
      if (currentCommandEnds.getOrDefault(partition, 0L) < commands.ends().get(partition)) {
        throw new IllegalStateException("Matching command source boundary was truncated");
      }
    }
  }
}
