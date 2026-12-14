package com.simplematch.unifiedmarketdata.store;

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
  private static final int PARTITIONS = 5;

  private RetainedSourceBounds() {}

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
      KafkaConsumer<byte[], byte[]> consumer, String topic, Duration timeout) {
    final var partitions = consumer.partitionsFor(topic, timeout);
    if (partitions == null || partitions.size() != PARTITIONS) {
      throw new IllegalStateException("Source topic must have exactly five physical partitions: "
          + topic);
    }
    final List<TopicPartition> result = new ArrayList<>(PARTITIONS);
    for (int partition = 0; partition < PARTITIONS; partition++) {
      final int expected = partition;
      if (partitions.stream().noneMatch(info -> info.partition() == expected)) {
        throw new IllegalStateException("Missing physical source partition " + expected);
      }
      result.add(new TopicPartition(topic, partition));
    }
    return List.copyOf(result);
  }

  static void requireZeroCommandBeginnings(KafkaConsumer<byte[], byte[]> consumer,
      Duration timeout) {
    final var commands = physicalPartitions(consumer, "matching.commands", timeout);
    final var beginnings = consumer.beginningOffsets(commands, timeout);
    for (var partition : commands) {
      if (!Long.valueOf(0).equals(beginnings.get(partition))) {
        throw new IllegalStateException("Retained Open Barrier source was truncated");
      }
    }
  }

  static void requireInitial(List<TopicPartition> commands,
      List<TopicPartition> events, Map<TopicPartition, Long> commandBegins,
      Map<TopicPartition, Long> commandEnds, Map<TopicPartition, Long> eventBegins,
      Map<TopicPartition, Long> eventEnds) {
    for (var partition : commands) {
      if (!Long.valueOf(0L).equals(commandBegins.get(partition))
          || commandEnds.getOrDefault(partition, 0L) < 1) {
        throw new IllegalStateException(
            "Initial matching.commands Open Barrier is missing or not fully retained");
      }
    }
    for (var partition : events) {
      if (!Long.valueOf(0L).equals(eventBegins.get(partition))
          || !Long.valueOf(0L).equals(eventEnds.get(partition))) {
        throw new IllegalStateException(
            "Fresh source proof requires five retained, empty matching.events partitions");
      }
    }
  }

  static void requireHistory(List<TopicPartition> commands,
      List<TopicPartition> events, Map<TopicPartition, Long> commandBegins,
      Map<TopicPartition, Long> commandEnds, Map<TopicPartition, Long> eventBegins) {
    for (var partition : commands) {
      if (!Long.valueOf(0L).equals(commandBegins.get(partition))
          || commandEnds.getOrDefault(partition, 0L) < 1) {
        throw new IllegalStateException("Retained Matching Open Barrier has been truncated");
      }
    }
    for (var partition : events) {
      if (!Long.valueOf(0L).equals(eventBegins.get(partition))) {
        throw new IllegalStateException("Retained matching.events physical history is truncated");
      }
    }
  }

  static void requireStableHistory(KafkaConsumer<byte[], byte[]> consumer,
      List<TopicPartition> commands, List<TopicPartition> events,
      Map<TopicPartition, Long> commandBegins, Map<TopicPartition, Long> eventBegins,
      Duration timeout) {
    if (!commandBegins.equals(consumer.beginningOffsets(commands, timeout))
        || !eventBegins.equals(consumer.beginningOffsets(events, timeout))) {
      throw new IllegalStateException("Retained Kafka source boundary changed during proof");
    }
  }

  static void requireStableEmpty(KafkaConsumer<byte[], byte[]> consumer,
      List<TopicPartition> commands, List<TopicPartition> events,
      Map<TopicPartition, Long> commandBegins, Map<TopicPartition, Long> commandEnds,
      Map<TopicPartition, Long> eventBegins, Map<TopicPartition, Long> eventEnds,
      Map<TopicPartition, Long> currentEventEnds,
      Duration timeout) {
    if (!commandBegins.equals(consumer.beginningOffsets(commands, timeout))
        || !eventBegins.equals(consumer.beginningOffsets(events, timeout))
        || !eventEnds.equals(currentEventEnds)) {
      throw new IllegalStateException("Initial Kafka source boundary changed during proof");
    }
    final var currentCommandEnds = consumer.endOffsets(commands, timeout);
    for (var partition : commands) {
      if (currentCommandEnds.getOrDefault(partition, 0L) < commandEnds.get(partition)) {
        throw new IllegalStateException("Matching command source boundary was truncated");
      }
    }
  }
}
