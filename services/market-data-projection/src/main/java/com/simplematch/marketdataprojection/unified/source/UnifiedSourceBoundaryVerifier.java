package com.simplematch.marketdataprojection.unified.source;

import com.google.protobuf.InvalidProtocolBufferException;
import com.simplematch.contracts.matching.runtime.v1.ArtifactIdentity;
import com.simplematch.contracts.matching.runtime.v1.CommandHeader;
import com.simplematch.contracts.matching.runtime.v1.MatchingCommand;
import com.simplematch.contracts.matching.runtime.v1.OpenBarrier;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;

/** Proves that all five Local Matching owners retain a reconstructible initial source boundary. */
public final class UnifiedSourceBoundaryVerifier {
  private static final String COMMANDS = "matching.commands";
  private static final String EVENTS = "matching.events";
  private static final int PARTITIONS = 5;
  private static final int FINAL_SCHEMA_VERSION = 1;
  private static final int FINAL_IDENTITY_VERSION = 1;

  private final Duration timeout;

  /** Uses a bounded broker-read deadline during Unified Market Data startup. */
  public UnifiedSourceBoundaryVerifier() {
    this(Duration.ofSeconds(10));
  }

  UnifiedSourceBoundaryVerifier(Duration timeout) {
    this.timeout = Objects.requireNonNull(timeout, "timeout");
    if (timeout.isZero() || timeout.isNegative()) {
      throw new IllegalArgumentException("source boundary verification timeout must be positive");
    }
  }

  /**
   * Uses separate, manually assigned, read-only consumers to verify retained commands and events.
   * Does not join or commit offsets in the actual Unified Market Data consumer group.
   *
   * @param commands isolated commands consumer, owned and closed by the caller
   * @param events isolated events consumer, owned and closed by the caller
   * @return immutable boundary proof required before source processing starts
   */
  public VerifiedUnifiedSourceBoundary verify(
      Consumer<Object, Object> commands, Consumer<Object, Object> events) {
    Objects.requireNonNull(commands, "commands");
    Objects.requireNonNull(events, "events");
    final List<TopicPartition> commandPartitions = expectedPartitions(COMMANDS, commands);
    final List<TopicPartition> eventPartitions = expectedPartitions(EVENTS, events);
    requireRetainedOffsets(COMMANDS, commands, commandPartitions);
    requireRetainedOffsets(EVENTS, events, eventPartitions);
    commands.assign(commandPartitions);
    for (TopicPartition partition : commandPartitions) {
      commands.seek(partition, 0L);
    }
    final Map<Integer, MatchingCommand> initialBarriers =
        BarrierProof.collectInitialBarriers(commands, timeout);
    return BarrierProof.pinBarriers(initialBarriers);
  }

  private List<TopicPartition> expectedPartitions(
      String topic, Consumer<Object, Object> consumer) {
    final List<PartitionInfo> metadata = consumer.partitionsFor(topic, timeout);
    if (metadata == null || metadata.size() != PARTITIONS) {
      throw new IllegalStateException(topic + " must contain exactly five Local partitions");
    }
    final Set<Integer> observed = new HashSet<>();
    for (PartitionInfo partition : metadata) {
      requireMetadataPartition(topic, partition, observed);
    }
    final List<TopicPartition> partitions = new ArrayList<>(PARTITIONS);
    for (int id = 0; id < PARTITIONS; id++) {
      if (!observed.contains(id)) {
        throw new IllegalStateException(topic + " is missing Local partition " + id);
      }
      partitions.add(new TopicPartition(topic, id));
    }
    return List.copyOf(partitions);
  }

  private static void requireMetadataPartition(
      String topic, PartitionInfo partition, Set<Integer> observed) {
    if (!topic.equals(partition.topic()) || partition.partition() < 0
        || partition.partition() >= PARTITIONS || !observed.add(partition.partition())) {
      throw new IllegalStateException(topic + " partition metadata is inconsistent");
    }
  }

  private void requireRetainedOffsets(
      String topic, Consumer<Object, Object> consumer, List<TopicPartition> partitions) {
    final Map<TopicPartition, Long> earliest = consumer.beginningOffsets(partitions, timeout);
    final Map<TopicPartition, Long> latest = consumer.endOffsets(partitions, timeout);
    for (TopicPartition partition : partitions) {
      requireRetainedPartition(topic, partition, earliest.get(partition), latest.get(partition));
    }
  }

  private static void requireRetainedPartition(
      String topic, TopicPartition partition, Long start, Long end) {
    if (start == null || start != 0L || end == null || end < start) {
      throw new IllegalStateException(
          topic + " partition " + partition.partition() + " lacks retained initial offset 0");
    }
    if (COMMANDS.equals(topic) && end == 0L) {
      throw new IllegalStateException(
          topic + " partition " + partition.partition() + " lacks an initial Open Barrier");
    }
  }

  /** Validates the individual retained barriers independently of Kafka topic metadata. */
  private static final class BarrierProof {
    private static Map<Integer, MatchingCommand> collectInitialBarriers(
        Consumer<Object, Object> commands, Duration timeout) {
      final Map<Integer, MatchingCommand> barriers = new HashMap<>(PARTITIONS);
      final long deadline = System.nanoTime() + timeout.toNanos();
      while (barriers.size() != PARTITIONS && System.nanoTime() < deadline) {
        for (ConsumerRecord<Object, Object> record : commands.poll(Duration.ofMillis(50))) {
          if (isInitialBarrierRecord(record)) {
            barriers.put(record.partition(), parseInitialBarrier(record));
          }
        }
      }
      for (int id = 0; id < PARTITIONS; id++) {
        if (!barriers.containsKey(id)) {
          throw new IllegalStateException(
              "matching.commands initial Open Barrier missing for partition " + id);
        }
      }
      return barriers;
    }

    private static boolean isInitialBarrierRecord(ConsumerRecord<Object, Object> record) {
      return record.offset() == 0L && COMMANDS.equals(record.topic())
          && record.partition() >= 0 && record.partition() < PARTITIONS;
    }

    private static MatchingCommand parseInitialBarrier(ConsumerRecord<Object, Object> record) {
      if (!(record.value() instanceof byte[] bytes)) {
        throw new IllegalStateException("matching.commands initial Open Barrier is not bytes");
      }
      try {
        final MatchingCommand command = MatchingCommand.parseFrom(bytes);
        if (!command.hasHeader() || !command.hasOpenBarrier()
            || !hasExactBarrierKey(record, command)) {
          throw new IllegalStateException(
              "matching.commands initial Open Barrier is invalid at partition "
                  + record.partition());
        }
        return command;
      } catch (InvalidProtocolBufferException invalid) {
        throw new IllegalStateException(
            "matching.commands initial Open Barrier cannot be decoded at partition "
                + record.partition(), invalid);
      }
    }

    private static boolean hasExactBarrierKey(
        ConsumerRecord<Object, Object> record, MatchingCommand command) {
      return record.key() instanceof byte[] rawKey && Arrays.equals(
          rawKey, command.getHeader().getCommandId().getBytes(StandardCharsets.UTF_8));
    }

    private static VerifiedUnifiedSourceBoundary pinBarriers(
        Map<Integer, MatchingCommand> initialBarriers) {
      String session = null;
      ArtifactIdentity artifact = null;
      String routing = null;
      String image = null;
      final Set<String> commandIds = new HashSet<>(PARTITIONS);
      for (int id = 0; id < PARTITIONS; id++) {
        final MatchingCommand command = initialBarriers.get(id);
        final CommandHeader header = command.getHeader();
        final OpenBarrier barrier = command.getOpenBarrier();
        requireValidBarrier(header, barrier, id);
        if (!commandIds.add(header.getCommandId())) {
          throw new IllegalStateException(
              "matching.commands initial Open Barriers contain a duplicate command ID");
        }
        if (session == null) {
          session = header.getTradingSessionId();
          artifact = header.getArtifactIdentity();
          routing = header.getRoutingAlgorithmVersion();
          image = barrier.getMatchingImageDigest();
        } else {
          requireSameBarrier(session, artifact, routing, image, header, barrier);
        }
      }
      return new VerifiedUnifiedSourceBoundary(session, artifact, routing, image);
    }

    private static void requireSameBarrier(
        String session, ArtifactIdentity artifact, String routing, String image,
        CommandHeader header, OpenBarrier barrier) {
      if (!session.equals(header.getTradingSessionId())) {
        throw new IllegalStateException("matching.commands Open Barrier trading sessions conflict");
      }
      if (!artifact.equals(header.getArtifactIdentity())) {
        throw new IllegalStateException("matching.commands Open Barrier artifacts conflict");
      }
      if (!routing.equals(header.getRoutingAlgorithmVersion())) {
        throw new IllegalStateException("matching.commands Open Barrier routing versions conflict");
      }
      if (!image.equals(barrier.getMatchingImageDigest())) {
        throw new IllegalStateException(
            "matching.commands Open Barrier Matching image digests conflict");
      }
    }

    private static void requireValidBarrier(
        CommandHeader header, OpenBarrier barrier, int partition) {
      final ArtifactIdentity identity = header.getArtifactIdentity();
      if (!validHeader(header, partition, identity) || !validOpenBarrier(barrier)) {
        throw new IllegalStateException(
            "matching.commands initial Open Barrier is invalid at partition " + partition);
      }
      try {
        if (!header.getTradingSessionId().equals(
            LocalDate.parse(identity.getTradingDay()) + "-regular")) {
          throw new IllegalStateException(
              "matching.commands initial Open Barrier has wrong trading session");
        }
        requireCanonicalCommandId(header.getCommandId());
      } catch (IllegalArgumentException invalid) {
        throw new IllegalStateException(
            "matching.commands initial Open Barrier has invalid identity at partition " + partition,
            invalid);
      }
    }

    private static void requireCanonicalCommandId(String commandId) {
      if (!UUID.fromString(commandId).toString().equals(commandId)) {
        throw new IllegalStateException(
            "matching.commands initial Open Barrier command ID is not a canonical UUID");
      }
    }

    private static boolean validHeader(
        CommandHeader header, int partition, ArtifactIdentity identity) {
      return header.getSchemaVersion() == FINAL_SCHEMA_VERSION
          && header.getPartitionId() == partition
          && identity.getContentSha256().matches("[0-9a-f]{64}")
          && !header.getRoutingAlgorithmVersion().isBlank();
    }

    private static boolean validOpenBarrier(OpenBarrier barrier) {
      return barrier.getExpectedPartitionCount() == PARTITIONS
          && barrier.getEventSchemaVersion() == FINAL_SCHEMA_VERSION
          && barrier.getEventIdentityVersion() == FINAL_IDENTITY_VERSION
          && barrier.getMatchingImageDigest().matches("sha256:[0-9a-f]{64}");
    }
  }
}
