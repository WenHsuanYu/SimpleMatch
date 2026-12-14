package com.simplematch.unifiedmarketdata.store;

import com.google.protobuf.InvalidProtocolBufferException;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventTransportValidator;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import javax.sql.DataSource;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

/**
 * Cold restart/rebalance source proof. Verifies, but never applies, retained business events.
 *
 * <p>Each PostgreSQL snapshot is fully audited and closed before Kafka is polled. A broker
 * scan checks every committed visible record through a captured last stable offset (including
 * unapplied PostgreSQL backlog); no Kafka consumer offset is committed or acknowledged.
 */
public final class KafkaRetainedHistoryVerifier {
  private static final int PARTITIONS = 5;
  private static final String COMMANDS = "matching.commands";
  private static final String EVENTS = "matching.events";

  /** Reconciles all five broker-owned visible histories with an already pinned durable source. */
  public void verify(String bootstrapServers, DataSource database, Duration timeout)
      throws SQLException {
    scan(bootstrapServers, database, timeout, ignored -> {});
  }

  JdbcPinnedSourceSnapshot verifyAssignment(
      String bootstrapServers, DataSource database, Duration timeout) throws SQLException {
    return scan(bootstrapServers, database, timeout, ignored -> {}).original();
  }

  /** Captures verified visible records for a separate, offline rebuild transaction. */
  VerifiedRetainedReplay capture(String bootstrapServers, DataSource database,
      Duration timeout, Path directory, long maximumBytes) throws SQLException, IOException {
    try (var capture = new VerifiedRetainedReplay.Capture(directory, maximumBytes)) {
      return capture.complete(scan(bootstrapServers, database, timeout, capture::append));
    }
  }

  record History(JdbcPinnedSourceSnapshot original,
                 List<JdbcUnifiedSourceLedger.Checkpoint> retained) {
    History {
      retained = List.copyOf(retained);
    }
  }

  private History scan(String bootstrapServers, DataSource database, Duration timeout,
      Consumer<ConsumerRecord<byte[], byte[]>> records) throws SQLException {
    Objects.requireNonNull(database, "PostgreSQL source owner");
    final JdbcPinnedSourceSnapshot pinned = JdbcPinnedSourceSnapshot.read(database, timeout);
    final var source = pinned.boundary();
    final var observed = new KafkaRetainedSourceVerifier().verifyHistoryBoundary(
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
    settings.put(ConsumerConfig.CLIENT_ID_CONFIG, "unified-retained-history-verification");
    final PartitionDigest[] digests;
    try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrapServers));
        var consumer = new KafkaConsumer<byte[], byte[]>(settings)) {
      requireTopicIds(admin, source, timeout);
      RetainedSourceBounds.requireDeleteOnlyEvents(admin, timeout);
      final List<TopicPartition> partitions =
          RetainedSourceBounds.physicalPartitions(consumer, EVENTS, timeout);
      final Map<TopicPartition, Long> begins = consumer.beginningOffsets(partitions, timeout);
      final Map<TopicPartition, Long> ends = consumer.endOffsets(partitions, timeout);
      digests = initialDigests(pinned, partitions, begins, ends, records);
      consumer.assign(partitions);
      for (var partition : partitions) {
        consumer.seek(partition, 0);
      }
      scanRetainedEvents(consumer, pinned, partitions, ends, digests, timeout);
      if (!begins.equals(consumer.beginningOffsets(partitions, timeout))) {
        throw new IllegalStateException("Retained Kafka source was truncated during verification");
      }
      requireNotShortened(consumer.endOffsets(partitions, timeout), ends, partitions);
      requireTopicIds(admin, source, timeout);
      RetainedSourceBounds.requireDeleteOnlyEvents(admin, timeout);
      RetainedSourceBounds.requireZeroCommandBeginnings(consumer, timeout);
    }
    // This is a new short transaction, not a PG lock held while scanning the broker.
    pinned.requireUnchanged(JdbcPinnedSourceSnapshot.read(database, timeout));
    return new History(pinned, Arrays.stream(digests).map(PartitionDigest::retained).toList());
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

  private static PartitionDigest[] initialDigests(JdbcPinnedSourceSnapshot pinned,
      List<TopicPartition> partitions, Map<TopicPartition, Long> begins,
      Map<TopicPartition, Long> ends, Consumer<ConsumerRecord<byte[], byte[]>> records) {
    final PartitionDigest[] digests = new PartitionDigest[PARTITIONS];
    for (int partition = 0; partition < PARTITIONS; partition++) {
      final var topicPartition = partitions.get(partition);
      final long lastStableOffset = ends.getOrDefault(topicPartition, -1L);
      final long expectedNext = pinned.checkpoint(partition).expectedNextOffset();
      if (!Long.valueOf(0).equals(begins.get(topicPartition)) || lastStableOffset < expectedNext) {
        throw new IllegalStateException(
            "Retained matching.events prefix is truncated or lacks PostgreSQL progress");
      }
      digests[partition] = new PartitionDigest(pinned.checkpoint(partition), records);
    }
    return digests;
  }

  private static void scanRetainedEvents(KafkaConsumer<byte[], byte[]> consumer,
      JdbcPinnedSourceSnapshot pinned, List<TopicPartition> partitions,
      Map<TopicPartition, Long> ends, PartitionDigest[] digests, Duration timeout) {
    final long deadline = System.nanoTime() + timeout.toNanos();
    while (!allComplete(consumer, partitions, ends, deadline) && System.nanoTime() < deadline) {
      final Duration remaining = remainingTime(deadline);
      final Duration pollTimeout =
          remaining.compareTo(Duration.ofMillis(200)) < 0 ? remaining : Duration.ofMillis(200);
      for (ConsumerRecord<byte[], byte[]> record : consumer.poll(pollTimeout)) {
        acceptRetainedRecord(record, pinned.boundary().generation(), partitions, ends, digests);
      }
    }
    if (!allComplete(consumer, partitions, ends, deadline)) {
      throw new IllegalStateException("Retained Kafka visible history is incomplete");
    }
    for (var digest : digests) {
      digest.requireVerifiedCheckpoint();
    }
  }

  private static void acceptRetainedRecord(ConsumerRecord<byte[], byte[]> record,
      JdbcUnifiedSourceLedger.Generation generation, List<TopicPartition> partitions,
      Map<TopicPartition, Long> ends, PartitionDigest[] digests) {
    final int partition = record.partition();
    if (!EVENTS.equals(record.topic()) || partition < 0 || partition >= PARTITIONS) {
      throw new IllegalStateException("Unexpected retained Kafka physical source");
    }
    if (record.offset() < ends.get(partitions.get(partition))) {
      digests[partition].accept(record, generation);
    }
  }

  private static boolean allComplete(KafkaConsumer<byte[], byte[]> consumer,
      List<TopicPartition> partitions, Map<TopicPartition, Long> ends, long deadline) {
    for (var partition : partitions) {
      if (consumer.position(partition, remainingTime(deadline)) < ends.get(partition)) {
        return false;
      }
    }
    return true;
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
          || !source.eventsTopicId().equals(eventsId)) {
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
    private final JdbcUnifiedSourceLedger.Checkpoint checkpoint;
    private final Consumer<ConsumerRecord<byte[], byte[]>> records;
    private long nextOffset;
    private boolean checkpointVerified;
    private byte[] prefix = new byte[32];
    private byte[] provenance = new byte[32];

    private PartitionDigest(JdbcUnifiedSourceLedger.Checkpoint checkpoint,
        Consumer<ConsumerRecord<byte[], byte[]>> records) {
      this.checkpoint = checkpoint;
      this.records = records;
      if (checkpoint.expectedNextOffset() == 0) {
        requireDurableMatch();
      }
    }

    private void accept(ConsumerRecord<byte[], byte[]> record,
        JdbcUnifiedSourceLedger.Generation generation) {
      if (record.offset() < nextOffset) {
        throw new IllegalStateException("Retained Kafka visible event order regressed");
      }
      if (record.offset() >= checkpoint.expectedNextOffset()) {
        requireVerifiedCheckpoint();
      }
      final FinalMatchingEventEnvelope envelope = validatedEnvelope(record);
      requireEventGeneration(envelope, generation);
      final var event = envelope.event();
      prefix = nextDigest(prefix, envelope.eventIdBytes(), envelope.payloadSha256(),
          record.offset(), null);
      provenance = nextDigest(provenance, envelope.eventIdBytes(), envelope.payloadSha256(),
          record.offset(), event.getSourceInputOffset());
      nextOffset = Math.addExact(record.offset(), 1);
      if (nextOffset == checkpoint.expectedNextOffset()) {
        requireDurableMatch();
      }
      records.accept(record);
    }

    private JdbcUnifiedSourceLedger.Checkpoint retained() {
      return new JdbcUnifiedSourceLedger.Checkpoint(
          nextOffset, prefix, provenance, checkpoint.generationId());
    }

    private static FinalMatchingEventEnvelope validatedEnvelope(
        ConsumerRecord<byte[], byte[]> record) {
      final FinalMatchingEventEnvelope envelope;
      try {
        envelope = FinalMatchingEventEnvelope.parse(record.value());
        FinalMatchingEventTransportValidator.requireKafkaRecord(
            record.key(), record.partition(), envelope, PARTITIONS);
      } catch (InvalidProtocolBufferException | IllegalArgumentException failed) {
        throw new IllegalStateException("Invalid retained Matching Event wire identity", failed);
      }
      return envelope;
    }

    private static void requireEventGeneration(FinalMatchingEventEnvelope envelope,
        JdbcUnifiedSourceLedger.Generation generation) {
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
        byte[] before, byte[] eventId, byte[] rawHash, long offset, Long inputOffset) {
      final MessageDigest hash;
      try {
        hash = MessageDigest.getInstance("SHA-256");
      } catch (NoSuchAlgorithmException unavailable) {
        throw new IllegalStateException("Retained source requires SHA-256", unavailable);
      }
      hash.update(before);
      hash.update(ByteBuffer.allocate(Long.BYTES).putLong(offset).array());
      hash.update(eventId);
      hash.update(rawHash);
      if (inputOffset != null) {
        hash.update(ByteBuffer.allocate(Long.BYTES).putLong(inputOffset).array());
      }
      return hash.digest();
    }
  }
}
