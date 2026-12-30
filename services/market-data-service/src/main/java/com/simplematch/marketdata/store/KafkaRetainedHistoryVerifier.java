package com.simplematch.marketdata.store;

import com.google.protobuf.InvalidProtocolBufferException;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventTransportValidator;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;

/** Cold restart/rebalance source proof. Verifies, but never applies, retained business events. */
public final class KafkaRetainedHistoryVerifier {
  private static final String COMMANDS = "matching.commands";
  private static final String EVENTS = "matching.events";
  private static final Duration DEFAULT_POLL_TIMEOUT = Duration.ofMillis(200);

  private final Duration pollTimeout;
  private final Duration lockTimeout;

  /** Creates a verifier with default poll and lock timeout settings. */
  public KafkaRetainedHistoryVerifier() {
    this(DEFAULT_POLL_TIMEOUT, JdbcTransactionDeadline.DEFAULT_LOCK_TIMEOUT);
  }

  KafkaRetainedHistoryVerifier(Duration pollTimeout, Duration lockTimeout) {
    this.pollTimeout = pollTimeout;
    this.lockTimeout = lockTimeout;
  }

  /** Reconciles all broker-owned visible histories with an already pinned durable source. */
  public void verify(String bootstrapServers, DataSourceTransactionManager manager,
      Duration timeout) {
    verifyAssignment(bootstrapServers, manager, timeout);
  }

  JdbcPinnedSourceSnapshot verifyAssignment(
      String bootstrapServers, DataSourceTransactionManager manager, Duration timeout) {
    final JdbcPinnedSourceSnapshot pinned =
        JdbcPinnedSourceSnapshot.read(manager, timeout, lockTimeout);
    final var source = pinned.boundary();
    final int partitionCount = source.generation().partitionCount();
    final var observed = new KafkaRetainedSourceVerifier(pollTimeout).verifyHistoryBoundary(
        bootstrapServers, source.generation(), source.matchingImageDigest(), timeout);
    requireSameSource(source, observed);

    final var settings = new Properties();
    settings.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
    settings.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
    settings.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
    settings.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
    settings.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, "false");
    settings.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");
    settings.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
    settings.put(ConsumerConfig.CLIENT_ID_CONFIG, "market-data-retained-history-verification");
    try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrapServers));
        var consumer = new KafkaConsumer<byte[], byte[]>(settings)) {
      requireTopicIds(admin, source, timeout);
      RetainedSourceBounds.requireDeleteOnlyEvents(admin, timeout);
      final List<TopicPartition> partitions =
          RetainedSourceBounds.physicalPartitions(consumer, EVENTS, partitionCount, timeout);
      final Map<TopicPartition, Long> begins = consumer.beginningOffsets(partitions, timeout);
      final Map<TopicPartition, Long> ends = consumer.endOffsets(partitions, timeout);
      final var scan =
          new PartitionScan(partitions, ends, initialDigests(pinned, partitions, begins, ends));
      consumer.assign(partitions);
      for (var partition : partitions) {
        consumer.seek(partition, 0);
      }
      scanRetainedEvents(consumer, pinned.boundary().generation(), scan, timeout);
      if (!begins.equals(consumer.beginningOffsets(partitions, timeout))) {
        throw new IllegalStateException("Retained Kafka source was truncated during verification");
      }
      requireNotShortened(consumer.endOffsets(partitions, timeout), ends, partitions);
      requireTopicIds(admin, source, timeout);
      RetainedSourceBounds.requireDeleteOnlyEvents(admin, timeout);
      RetainedSourceBounds.requireZeroCommandBeginnings(consumer, partitionCount, timeout);
    }
    pinned.requireUnchanged(JdbcPinnedSourceSnapshot.read(manager, timeout, lockTimeout));
    return pinned;
  }

  private static void requireSameSource(
      VerifiedSourceBoundary expected, VerifiedSourceBoundary observed) {
    if (!expected.generation().equals(observed.generation())
        || !expected.matchingImageDigest().equals(observed.matchingImageDigest())
        || !expected.commandsTopicId().equals(observed.commandsTopicId())
        || !expected.eventsTopicId().equals(observed.eventsTopicId())
        || !Arrays.equals(expected.openBarriersSha256(), observed.openBarriersSha256())) {
      throw new IllegalStateException("Kafka source differs from the durable pinned generation");
    }
  }

  private static List<PartitionDigest> initialDigests(JdbcPinnedSourceSnapshot pinned,
      List<TopicPartition> partitions, Map<TopicPartition, Long> begins,
      Map<TopicPartition, Long> ends) {
    final int partitionCount = pinned.boundary().generation().partitionCount();
    final List<PartitionDigest> digests = new ArrayList<>(partitionCount);
    for (int partition = 0; partition < partitionCount; partition++) {
      final var topicPartition = partitions.get(partition);
      final long lastStableOffset = ends.getOrDefault(topicPartition, -1L);
      final long expectedNext = pinned.checkpoint(partition).expectedNextOffset();
      if (!Long.valueOf(0).equals(begins.get(topicPartition)) || lastStableOffset < expectedNext) {
        throw new IllegalStateException(
            "Retained matching.events prefix is truncated or lacks PostgreSQL progress");
      }
      digests.add(new PartitionDigest(pinned.checkpoint(partition)));
    }
    return List.copyOf(digests);
  }

  private void scanRetainedEvents(
      KafkaConsumer<byte[], byte[]> consumer,
      JdbcSourceLedger.Generation generation,
      PartitionScan scan,
      Duration timeout) {
    final long deadline = System.nanoTime() + timeout.toNanos();
    while (!scan.allComplete(consumer, deadline) && System.nanoTime() < deadline) {
      final Duration remaining = remainingTime(deadline);
      final Duration currentPoll =
          remaining.compareTo(pollTimeout) < 0 ? remaining : pollTimeout;
      for (ConsumerRecord<byte[], byte[]> record : consumer.poll(currentPoll)) {
        scan.accept(record, generation);
      }
    }
    if (!scan.allComplete(consumer, deadline)) {
      throw new IllegalStateException("Retained Kafka visible history is incomplete");
    }
    scan.requireVerifiedCheckpoints();
  }

  private record PartitionScan(
      List<TopicPartition> partitions, Map<TopicPartition, Long> ends,
      List<PartitionDigest> digests) {
    private boolean allComplete(KafkaConsumer<byte[], byte[]> consumer, long deadline) {
      for (var partition : partitions) {
        if (consumer.position(partition, remainingTime(deadline)) < ends.get(partition)) {
          return false;
        }
      }
      return true;
    }

    private void accept(
        ConsumerRecord<byte[], byte[]> record, JdbcSourceLedger.Generation generation) {
      final int partition = record.partition();
      if (!EVENTS.equals(record.topic())
          || partition < 0 || partition >= generation.partitionCount()) {
        throw new IllegalStateException("Unexpected retained Kafka physical source");
      }
      if (record.offset() < ends.get(partitions.get(partition))) {
        digests.get(partition).accept(record, generation);
      }
    }

    private void requireVerifiedCheckpoints() {
      for (var digest : digests) {
        digest.requireVerifiedCheckpoint();
      }
    }
  }

  private static Duration remainingTime(long deadline) {
    return Duration.ofNanos(Math.max(0, deadline - System.nanoTime()));
  }

  private static void requireNotShortened(Map<TopicPartition, Long> current,
      Map<TopicPartition, Long> earlier, List<TopicPartition> partitions) {
    for (var partition : partitions) {
      if (current.getOrDefault(partition, -1L) < earlier.get(partition)) {
        throw new IllegalStateException("Retained matching.events end offset decreased");
      }
    }
  }

  private static void requireTopicIds(
      Admin admin, VerifiedSourceBoundary source, Duration timeout) {
    try {
      final var metadata = admin.describeTopics(List.of(COMMANDS, EVENTS))
          .allTopicNames().get(timeout.toMillis(), TimeUnit.MILLISECONDS);
      final Uuid commandsId = metadata.get(COMMANDS).topicId();
      final Uuid eventsId = metadata.get(EVENTS).topicId();
      if (!source.commandsTopicId().equals(commandsId)
          || !source.eventsTopicId().equals(eventsId)
          || metadata.get(COMMANDS).partitions().size() != source.generation().partitionCount()
          || metadata.get(EVENTS).partitions().size() != source.generation().partitionCount()) {
        throw new IllegalStateException("Kafka topic instance changed after generation pin");
      }
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("Interrupted Kafka topic identity verification", interrupted);
    } catch (ExecutionException | TimeoutException unavailable) {
      throw new IllegalStateException("Kafka topic identity is unavailable", unavailable);
    }
  }

  private static final class PartitionDigest {
    private final JdbcSourceLedger.Checkpoint checkpoint;
    private long nextOffset;
    private boolean checkpointVerified;
    private byte[] prefix = new byte[32];
    private byte[] provenance = new byte[32];

    private PartitionDigest(JdbcSourceLedger.Checkpoint checkpoint) {
      this.checkpoint = checkpoint;
      if (checkpoint.expectedNextOffset() == 0) {
        requireDurableMatch();
      }
    }

    private void accept(ConsumerRecord<byte[], byte[]> record,
        JdbcSourceLedger.Generation generation) {
      if (record.offset() < nextOffset) {
        throw new IllegalStateException("Retained Kafka visible event order regressed");
      }
      if (record.offset() >= checkpoint.expectedNextOffset()) {
        requireVerifiedCheckpoint();
      }
      final var envelope = validatedEnvelope(record, generation.partitionCount());
      requireEventGeneration(envelope, generation);
      final var event = envelope.event();
      prefix = nextDigest(prefix, envelope, record.offset(), null);
      provenance = nextDigest(provenance, envelope, record.offset(), event.getSourceInputOffset());
      nextOffset = Math.addExact(record.offset(), 1);
      if (nextOffset == checkpoint.expectedNextOffset()) {
        requireDurableMatch();
      }
    }

    private static FinalMatchingEventEnvelope validatedEnvelope(
        ConsumerRecord<byte[], byte[]> record, int partitionCount) {
      final FinalMatchingEventEnvelope envelope;
      try {
        envelope = FinalMatchingEventEnvelope.parse(record.value());
        FinalMatchingEventTransportValidator.requireKafkaRecord(
            record.key(), record.partition(), envelope, partitionCount);
      } catch (InvalidProtocolBufferException | IllegalArgumentException failed) {
        throw new IllegalStateException("Invalid retained Matching Event wire identity", failed);
      }
      return envelope;
    }

    private static void requireEventGeneration(FinalMatchingEventEnvelope envelope,
        JdbcSourceLedger.Generation generation) {
      final var event = envelope.event();
      if (!generation.tradingSessionId().equals(event.getTradingSessionId())
          || !generation.artifactDay().toString()
              .equals(event.getArtifactIdentity().getTradingDay())
          || !generation.artifactSha256()
              .equals(event.getArtifactIdentity().getContentSha256())
          || !generation.routingAlgorithmVersion().equals(event.getRoutingAlgorithmVersion())) {
        throw new IllegalStateException("Matching Event differs from pinned generation");
      }
    }

    private void requireDurableMatch() {
      if (!Arrays.equals(checkpoint.prefixSha256(), prefix)
          || !Arrays.equals(checkpoint.sourceProvenanceSha256(), provenance)) {
        throw new IllegalStateException("Kafka retained prefix differs from PostgreSQL dual SHA");
      }
      checkpointVerified = true;
    }

    private void requireVerifiedCheckpoint() {
      if (!checkpointVerified) {
        throw new IllegalStateException("Kafka retained prefix lacks durable checkpoint position");
      }
    }

    private static byte[] nextDigest(
        byte[] before, FinalMatchingEventEnvelope envelope, long offset, Long inputOffset) {
      final MessageDigest hash;
      try {
        hash = MessageDigest.getInstance("SHA-256");
      } catch (NoSuchAlgorithmException unavailable) {
        throw new IllegalStateException("Retained source requires SHA-256", unavailable);
      }
      hash.update(before);
      hash.update(ByteBuffer.allocate(Long.BYTES).putLong(offset).array());
      hash.update(envelope.eventIdBytes());
      hash.update(envelope.payloadSha256());
      if (inputOffset != null) {
        hash.update(ByteBuffer.allocate(Long.BYTES).putLong(inputOffset).array());
      }
      return hash.digest();
    }
  }
}
