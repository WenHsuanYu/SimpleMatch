package com.simplematch.unifiedmarketdata.store;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.IntStream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

/**
 * Proves the fresh Local session's retained five Open Barriers without holding a PG transaction.
 *
 * <p>This startup slice deliberately accepts only the initial empty matching.events logs:
 * once any events exist, complete event-history reconstruction requires the next source-reader
 * slice. It never skips records or manufactures a retained boundary.
 */
public final class KafkaRetainedSourceVerifier {
  private static final String COMMANDS = "matching.commands";
  private static final String EVENTS = "matching.events";
  private static final int PARTITIONS = 5;

  /** Reads the actual physical Kafka positions and command bytes before authorizing a PG pin. */
  public VerifiedSourceBoundary verify(String bootstrapServers,
      JdbcUnifiedSourceLedger.Generation generation, String matchingImageDigest,
      Duration timeout) {
    return verifyBoundary(bootstrapServers, generation, matchingImageDigest, timeout, true);
  }

  /** Authenticates original barriers while allowing retained events in a pre-pinned generation. */
  VerifiedSourceBoundary verifyHistoryBoundary(String bootstrapServers,
      JdbcUnifiedSourceLedger.Generation generation, String matchingImageDigest,
      Duration timeout) {
    return verifyBoundary(bootstrapServers, generation, matchingImageDigest, timeout, false);
  }

  private VerifiedSourceBoundary verifyBoundary(String bootstrapServers,
      JdbcUnifiedSourceLedger.Generation generation, String matchingImageDigest,
      Duration timeout, boolean emptyOnly) {
    validateRequest(bootstrapServers, generation, matchingImageDigest, timeout);
    final var settings = new Properties();
    settings.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
    settings.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
    settings.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
    settings.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
    settings.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, "false");
    settings.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");
    settings.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
    settings.put(ConsumerConfig.CLIENT_ID_CONFIG, "unified-retained-source-proof");
    try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrapServers));
        var consumer = new KafkaConsumer<byte[], byte[]>(settings)) {
      final TopicInstances topicInstances = readTopicInstances(admin, timeout);
      final List<TopicPartition> commands = physicalPartitions(consumer, COMMANDS, timeout);
      final List<TopicPartition> events = physicalPartitions(consumer, EVENTS, timeout);
      final Map<TopicPartition, Long> commandBegins = consumer.beginningOffsets(commands, timeout);
      final Map<TopicPartition, Long> commandEnds = consumer.endOffsets(commands, timeout);
      final Map<TopicPartition, Long> eventBegins = consumer.beginningOffsets(events, timeout);
      final Map<TopicPartition, Long> eventEnds = consumer.endOffsets(events, timeout);
      if (emptyOnly) {
        RetainedSourceBounds.requireInitial(
            commands, events, commandBegins, commandEnds, eventBegins, eventEnds);
      } else {
        RetainedSourceBounds.requireHistory(
            commands, events, commandBegins, commandEnds, eventBegins);
      }
      final byte[] barrierFingerprint =
          verifyRetainedBarriers(consumer, commands, generation, matchingImageDigest, timeout);
      if (emptyOnly) {
        RetainedSourceBounds.requireStableEmpty(
            consumer, commands, events,
            commandBegins, commandEnds, eventBegins, eventEnds, timeout);
      } else {
        RetainedSourceBounds.requireStableHistory(
            consumer, commands, events, commandBegins, eventBegins, timeout);
      }
      if (!topicInstances.equals(readTopicInstances(admin, timeout))) {
        throw new IllegalStateException("Kafka source topic instance changed during proof");
      }
      return new VerifiedSourceBoundary(generation, matchingImageDigest, new long[PARTITIONS],
          topicInstances.commands(), topicInstances.events(), barrierFingerprint);
    }
  }

  private record TopicInstances(Uuid commands, Uuid events) {}

  private static TopicInstances readTopicInstances(Admin admin, Duration timeout) {
    try {
      final var topics = admin.describeTopics(List.of(COMMANDS, EVENTS))
          .allTopicNames().get(timeout.toMillis(), TimeUnit.MILLISECONDS);
      return new TopicInstances(
          requireTopicId(topics.get(COMMANDS)), requireTopicId(topics.get(EVENTS)));
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(
          "Interrupted while proving Kafka topic identity", interrupted);
    } catch (ExecutionException | TimeoutException unavailable) {
      throw new IllegalStateException("Cannot verify broker-owned Kafka topic IDs", unavailable);
    }
  }

  private static Uuid requireTopicId(TopicDescription description) {
    if (description == null || description.topicId() == null
        || Uuid.ZERO_UUID.equals(description.topicId())) {
      throw new IllegalStateException("Missing broker-owned Kafka source topic ID");
    }
    return description.topicId();
  }

  private static void validateRequest(String bootstrapServers,
      JdbcUnifiedSourceLedger.Generation generation, String matchingImageDigest,
      Duration timeout) {
    Objects.requireNonNull(generation, "generation");
    if (bootstrapServers == null || bootstrapServers.isBlank() || timeout == null
        || timeout.isNegative() || timeout.isZero()
        || timeout.compareTo(Duration.ofSeconds(60)) > 0) {
      throw new IllegalArgumentException("Invalid retained-source verification inputs");
    }
    requireImageIdentity(matchingImageDigest, generation);
  }

  private static void requireImageIdentity(String matchingImageDigest,
      JdbcUnifiedSourceLedger.Generation generation) {
    if (matchingImageDigest == null
        || !matchingImageDigest.matches("sha256:[0-9a-f]{64}")) {
      throw new IllegalArgumentException("Invalid Matching image identity");
    }
    if (!generation.tradingSessionId().equals(generation.artifactDay() + "-regular")) {
      throw new IllegalArgumentException("Open Barrier session does not match artifact day");
    }
  }

  private static byte[] verifyRetainedBarriers(KafkaConsumer<byte[], byte[]> consumer,
      List<TopicPartition> commands, JdbcUnifiedSourceLedger.Generation generation,
      String matchingImageDigest, Duration timeout) {
    consumer.assign(commands);
    for (var partition : commands) {
      consumer.seek(partition, 0);
    }
    final Map<Integer, ConsumerRecord<byte[], byte[]>> observed = new HashMap<>();
    final Set<String> commandIds = new HashSet<>();
    final long deadline = System.nanoTime() + timeout.toNanos();
    while (observed.size() < PARTITIONS && System.nanoTime() < deadline) {
      for (ConsumerRecord<byte[], byte[]> record : consumer.poll(Duration.ofMillis(200))) {
        acceptFirstBarrier(record, generation, matchingImageDigest, observed, commandIds);
      }
    }
    if (observed.size() != PARTITIONS) {
      throw new IllegalStateException("Five retained Open Barriers were not observable");
    }
    return RetainedOpenBarrierValidator.fingerprint(
        IntStream.range(0, PARTITIONS).mapToObj(observed::get).toList());
  }

  private static void acceptFirstBarrier(ConsumerRecord<byte[], byte[]> record,
      JdbcUnifiedSourceLedger.Generation generation, String matchingImageDigest,
      Map<Integer, ConsumerRecord<byte[], byte[]>> observed, Set<String> commandIds) {
    // Later commands are legitimate backlog, not part of the retained Open Barrier proof.
    if (record.offset() != 0) {
      return;
    }
    if (observed.containsKey(record.partition())) {
      throw new IllegalStateException("Duplicate physical Open Barrier");
    }
    if (!commandIds.add(RetainedOpenBarrierValidator.verify(
        record, generation, matchingImageDigest))) {
      throw new IllegalStateException("Duplicate Open Barrier command ID across partitions");
    }
    observed.put(record.partition(), record);
  }

  private static List<TopicPartition> physicalPartitions(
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

}
