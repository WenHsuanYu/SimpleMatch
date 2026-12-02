package com.simplematch.unifiedmarketdata.store;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;

/** Physical source-boundary policy shared by fresh-empty and retained-history proofs. */
final class RetainedSourceBounds {
  private RetainedSourceBounds() {}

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
      Duration timeout) {
    if (!commandBegins.equals(consumer.beginningOffsets(commands, timeout))
        || !eventBegins.equals(consumer.beginningOffsets(events, timeout))
        || !eventEnds.equals(consumer.endOffsets(events, timeout))) {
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
