package com.simplematch.marketdata.store;

import java.time.Duration;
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
 * Proves the fresh session's retained Open Barriers without holding a PG transaction.
 *
 * <p>This startup slice deliberately accepts only the initial empty matching.events logs:
 * once any events exist, complete event-history reconstruction requires the next source-reader
 * slice. It never skips records or manufactures a retained boundary.
 */
public final class KafkaRetainedSourceVerifier {
  private static final String COMMANDS = "matching.commands";
  private static final String EVENTS = "matching.events";
  private static final Duration DEFAULT_POLL_TIMEOUT = Duration.ofMillis(200);

  private final Duration pollTimeout;

  /** Creates a verifier with the default verification poll interval. */
  public KafkaRetainedSourceVerifier() {
    this(DEFAULT_POLL_TIMEOUT);
  }

  KafkaRetainedSourceVerifier(Duration pollTimeout) {
    this.pollTimeout = pollTimeout;
  }

  /** Reads the actual physical Kafka positions and command bytes before authorizing a PG pin. */
  public VerifiedSourceBoundary verify(String bootstrapServers,
      JdbcSourceLedger.Generation generation, String matchingImageDigest,
      Duration timeout) {
    return verifyBoundary(
        new VerificationTarget(bootstrapServers, generation, matchingImageDigest, timeout), true);
  }

  /** Authenticates original barriers while allowing retained events in a pre-pinned generation. */
  VerifiedSourceBoundary verifyHistoryBoundary(String bootstrapServers,
      JdbcSourceLedger.Generation generation, String matchingImageDigest,
      Duration timeout) {
    return verifyBoundary(
        new VerificationTarget(bootstrapServers, generation, matchingImageDigest, timeout), false);
  }

  private VerifiedSourceBoundary verifyBoundary(VerificationTarget target, boolean emptyOnly) {
    final int partitionCount = target.generation().partitionCount();
    final Duration timeout = target.timeout();
    final var settings = new Properties();
    settings.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, target.bootstrapServers());
    settings.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
    settings.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
    settings.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
    settings.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, "false");
    settings.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");
    settings.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
    settings.put(ConsumerConfig.CLIENT_ID_CONFIG, "market-data-retained-source-proof");
    try (var admin = Admin.create(Map.of("bootstrap.servers", target.bootstrapServers()));
        var consumer = new KafkaConsumer<byte[], byte[]>(settings)) {
      final VerifiedSourceBoundary.TopicInstances topicInstances =
          readTopicInstances(admin, partitionCount, timeout);
      RetainedSourceBounds.requireDeleteOnlyEvents(admin, timeout);
      final List<TopicPartition> commands =
          RetainedSourceBounds.physicalPartitions(consumer, COMMANDS, partitionCount, timeout);
      final List<TopicPartition> events =
          RetainedSourceBounds.physicalPartitions(consumer, EVENTS, partitionCount, timeout);
      final var commandBounds = new RetainedSourceBounds.TopicBounds(commands,
          consumer.beginningOffsets(commands, timeout), consumer.endOffsets(commands, timeout));
      final var eventBounds = new RetainedSourceBounds.TopicBounds(events,
          consumer.beginningOffsets(events, timeout),
          emptyOnly ? RetainedSourceBounds.physicalEnds(admin, events, timeout) : Map.of());
      if (emptyOnly) {
        RetainedSourceBounds.requireInitial(commandBounds, eventBounds);
      } else {
        RetainedSourceBounds.requireHistory(commandBounds, eventBounds);
      }
      final byte[] barrierFingerprint = verifyRetainedBarriers(consumer, commands, target);
      if (emptyOnly) {
        RetainedSourceBounds.requireStableEmpty(
            consumer,
            new RetainedSourceBounds.SourceBounds(commandBounds, eventBounds),
            RetainedSourceBounds.physicalEnds(admin, events, timeout),
            timeout);
      } else {
        RetainedSourceBounds.requireStableHistory(consumer, commandBounds, eventBounds, timeout);
      }
      if (!topicInstances.equals(readTopicInstances(admin, partitionCount, timeout))) {
        throw new IllegalStateException("Kafka source topic instance changed during proof");
      }
      RetainedSourceBounds.requireDeleteOnlyEvents(admin, timeout);
      return new VerifiedSourceBoundary(
          target.generation(),
          target.matchingImageDigest(),
          topicInstances,
          new VerifiedSourceBoundary.OpenBarrierProof(
              new long[partitionCount], barrierFingerprint));
    }
  }

  private record VerificationTarget(
      String bootstrapServers,
      JdbcSourceLedger.Generation generation,
      String matchingImageDigest,
      Duration timeout) {
    VerificationTarget {
      Objects.requireNonNull(generation, "generation");
      if (bootstrapServers == null || bootstrapServers.isBlank() || timeout == null
          || timeout.isNegative() || timeout.isZero()) {
        throw new IllegalArgumentException("Invalid retained-source verification inputs");
      }
      requireImageIdentity(matchingImageDigest, generation);
    }
  }

  private static VerifiedSourceBoundary.TopicInstances readTopicInstances(
      Admin admin, int partitionCount, Duration timeout) {
    try {
      final var topics = admin.describeTopics(List.of(COMMANDS, EVENTS))
          .allTopicNames().get(timeout.toMillis(), TimeUnit.MILLISECONDS);
      return new VerifiedSourceBoundary.TopicInstances(
          requireTopicId(topics.get(COMMANDS), partitionCount),
          requireTopicId(topics.get(EVENTS), partitionCount));
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(
          "Interrupted while proving Kafka topic identity", interrupted);
    } catch (ExecutionException | TimeoutException unavailable) {
      throw new IllegalStateException("Cannot verify broker-owned Kafka topic IDs", unavailable);
    }
  }

  private static Uuid requireTopicId(TopicDescription description, int partitionCount) {
    if (description == null || description.topicId() == null
        || Uuid.ZERO_UUID.equals(description.topicId())
        || description.partitions().size() != partitionCount) {
      throw new IllegalStateException(
          "Missing Kafka source topic ID or mismatched selected topology");
    }
    return description.topicId();
  }

  private static void requireImageIdentity(String matchingImageDigest,
      JdbcSourceLedger.Generation generation) {
    if (matchingImageDigest == null
        || !matchingImageDigest.matches("sha256:[0-9a-f]{64}")) {
      throw new IllegalArgumentException("Invalid Matching image identity");
    }
    if (!generation.tradingSessionId().equals(generation.artifactDay() + "-regular")) {
      throw new IllegalArgumentException("Open Barrier session does not match artifact day");
    }
  }

  private byte[] verifyRetainedBarriers(
      KafkaConsumer<byte[], byte[]> consumer,
      List<TopicPartition> commands,
      VerificationTarget target) {
    final JdbcSourceLedger.Generation generation = target.generation();
    consumer.assign(commands);
    for (var partition : commands) {
      consumer.seek(partition, 0);
    }
    final Map<Integer, ConsumerRecord<byte[], byte[]>> observed = new HashMap<>();
    final Set<String> commandIds = new HashSet<>();
    final long deadline = System.nanoTime() + target.timeout().toNanos();
    while (observed.size() < generation.partitionCount() && System.nanoTime() < deadline) {
      for (ConsumerRecord<byte[], byte[]> record : consumer.poll(pollTimeout)) {
        acceptFirstBarrier(record, target, observed, commandIds);
      }
    }
    if (observed.size() != generation.partitionCount()) {
      throw new IllegalStateException("All selected retained Open Barriers were not observable");
    }
    return RetainedOpenBarrierValidator.fingerprint(
        IntStream.range(0, generation.partitionCount()).mapToObj(observed::get).toList(),
        generation.partitionCount());
  }

  private static void acceptFirstBarrier(
      ConsumerRecord<byte[], byte[]> record,
      VerificationTarget target,
      Map<Integer, ConsumerRecord<byte[], byte[]>> observed,
      Set<String> commandIds) {
    // Later commands are legitimate backlog, not part of the retained Open Barrier proof.
    if (record.offset() != 0) {
      return;
    }
    if (observed.containsKey(record.partition())) {
      throw new IllegalStateException("Duplicate physical Open Barrier");
    }
    if (!commandIds.add(RetainedOpenBarrierValidator.verify(
        record, target.generation(), target.matchingImageDigest()))) {
      throw new IllegalStateException("Duplicate Open Barrier command ID across partitions");
    }
    observed.put(record.partition(), record);
  }

}
