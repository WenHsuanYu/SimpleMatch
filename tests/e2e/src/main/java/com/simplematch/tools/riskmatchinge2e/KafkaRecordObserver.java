package com.simplematch.tools.riskmatchinge2e;

import com.simplematch.marketreference.MatchingTopologyProfile;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.UUID;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;

/**
 * Owns Kafka consumer state and observes physical records within a bounded delivery window.
 *
 * <p>The observer uses a unique ephemeral consumer group, explicitly assigns every expected
 * partition, and seeks to offsets captured before Risk admission.
 */
final class KafkaRecordObserver implements AutoCloseable {
  private static final Duration METADATA_TIMEOUT = Duration.ofSeconds(15);
  private static final Duration POLL_INTERVAL = Duration.ofMillis(250);
  private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(5);

  private final KafkaConsumer<String, byte[]> consumer;
  private final String topic;
  private final int expectedPartitions;
  private final List<TopicPartition> partitions;
  private final CommandDeadline commandDeadline;

  /** Creates a plaintext local-lab consumer over the production-shaped topic contract. */
  KafkaRecordObserver(String bootstrapServers, String topic, String runId) {
    this(bootstrapServers, new TopicTarget(topic, MatchingTopologyProfile.FIVE_PARTITIONS),
        runId, null);
  }

  KafkaRecordObserver(String bootstrapServers, TopicTarget target, String runId) {
    this(bootstrapServers, target, runId, null);
  }

  /** Restricts the optional command observer to the CLI's original monotonic deadline. */
  KafkaRecordObserver(
      String bootstrapServers, TopicTarget target, String runId, long deadlineNanos) {
    this(bootstrapServers, target, runId, new CommandDeadline(deadlineNanos, System::nanoTime));
  }

  private KafkaRecordObserver(
      String bootstrapServers, TopicTarget target, String runId, CommandDeadline commandDeadline) {
    Objects.requireNonNull(target, "topic target is required");
    this.topic = target.topic();
    expectedPartitions = target.profile().partitionCount();
    this.commandDeadline = commandDeadline;

    final Properties properties = new Properties();
    properties.put(
        ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
        requireText(bootstrapServers, "bootstrap servers"));
    properties.put(
        ConsumerConfig.GROUP_ID_CONFIG,
        "simplematch-rm1-e2e-" + requireText(runId, "run id"));
    properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
    // Every observation explicitly seeks. A reset would hide lost source history.
    properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");
    properties.put(
        ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
        StringDeserializer.class.getName());
    properties.put(
        ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
        ByteArrayDeserializer.class.getName());
    properties.put(
        ConsumerConfig.CLIENT_ID_CONFIG,
        "simplematch-rm1-e2e-" + UUID.randomUUID());
    properties.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");

    consumer = new KafkaConsumer<>(properties);

    try {
      final List<PartitionInfo> metadata =
          consumer.partitionsFor(this.topic,
              CommandDeadline.bounded(commandDeadline, METADATA_TIMEOUT));
      if (metadata.size() != expectedPartitions) {
        throw new IllegalStateException(
            this.topic
                + " has "
                + metadata.size()
                + " partitions. The selected profile requires "
                + expectedPartitions);
      }
      partitions =
          metadata.stream()
              .map(info -> new TopicPartition(this.topic, info.partition()))
              .sorted(Comparator.comparingInt(TopicPartition::partition))
              .toList();
      for (int partition = 0; partition < expectedPartitions; partition++) {
        if (partitions.get(partition).partition() != partition) {
          throw new IllegalStateException(this.topic + " must expose partitions 0 through "
              + (expectedPartitions - 1));
        }
      }
    } catch (RuntimeException failure) {
      try {
        close();
      } catch (RuntimeException cleanup) {
        failure.addSuppressed(cleanup);
      }
      throw failure;
    }
  }

  /** Captures the current end offset of every expected partition. */
  Map<Integer, Long> snapshotEndOffsets() {
    final Map<TopicPartition, Long> endOffsets =
        consumer.endOffsets(partitions, CommandDeadline.bounded(commandDeadline, METADATA_TIMEOUT));

    final Map<Integer, Long> result = new LinkedHashMap<>();

    for (TopicPartition partition : partitions) {
      result.put(partition.partition(), endOffsets.get(partition));
    }

    return Map.copyOf(result);
  }

  /**
   * Collects matching physical deliveries within a bounded observation window.
   *
   * <p>The observation starts from the supplied partition offsets. After the first matching
   * record appears, the observer freezes the then-current end offsets and drains every partition
   * to that boundary. This captures duplicates already published in the same delivery window
   * without turning the probe into an unbounded Kafka consumer.
   *
   * @param matchesCommand the physical or logical command identity predicate
   * @param offsetsBefore the partition offsets captured before Risk submission
   * @param timeout the maximum observation duration
   * @return immutable matching records in poll order
   */
  List<ObservedRecord> collectMatches(
      Predicate<ObservedRecord> matchesCommand,
      Map<Integer, Long> offsetsBefore,
      Duration timeout) {
    Objects.requireNonNull(matchesCommand, "command predicate is required");
    Objects.requireNonNull(offsetsBefore, "offset boundary is required");
    Objects.requireNonNull(timeout, "timeout is required");

    if (timeout.isZero() || timeout.isNegative()) {
      throw new IllegalArgumentException("observation timeout must be positive");
    }
    final long now = System.nanoTime();
    final long budgetNanos = commandDeadline == null ? timeout.toNanos()
        : commandDeadline.requireRemaining(timeout).toNanos();
    final var deadline = new CommandDeadline(now + budgetNanos, System::nanoTime);
    seekToBoundary(offsetsBefore, deadline);
    final List<ObservedRecord> matches = new ArrayList<>();
    Map<TopicPartition, Long> terminalEndOffsets = null;

    while (true) {
      pollMatches(matchesCommand, matches, terminalEndOffsets, deadline);

      if (terminalEndOffsets == null && !matches.isEmpty()) {
        terminalEndOffsets =
            consumer.endOffsets(partitions,
                deadline.requireRemaining(METADATA_TIMEOUT));
      }

      if (terminalEndOffsets != null && reachedAll(terminalEndOffsets, deadline)) {
        final var terminal = terminalEndOffsets;
        final var observed = matches.stream()
            .filter(record -> record.offset()
                < terminal.get(new TopicPartition(topic, record.partition())))
            .toList();
        if (observed.isEmpty()) {
          throw new IllegalStateException("Matching command is outside its frozen range");
        }
        deadline.requireRemaining(Duration.ofNanos(1));
        return observed;
      }
    }
  }

  /** Collects every physical record inside one caller-frozen offset range. */
  List<ObservedRecord> collectRange(
      Map<Integer, Long> offsetsBefore,
      Map<Integer, Long> offsetsAfter,
      CommandDeadline deadline) {
    Objects.requireNonNull(offsetsBefore, "baseline offset boundary is required");
    Objects.requireNonNull(offsetsAfter, "terminal offset boundary is required");
    Objects.requireNonNull(deadline, "deadline is required");
    requireCompleteBoundary(offsetsBefore, "baseline");
    requireCompleteBoundary(offsetsAfter, "terminal");

    seekToBoundary(offsetsBefore, deadline);
    final Map<TopicPartition, Long> terminalOffsets = new LinkedHashMap<>();
    for (TopicPartition partition : partitions) {
      final long before = offsetsBefore.get(partition.partition());
      final long after = offsetsAfter.get(partition.partition());
      if (after < before) {
        throw new IllegalArgumentException("terminal offset precedes baseline offset");
      }
      terminalOffsets.put(partition, after);
    }

    final List<ObservedRecord> records = new ArrayList<>();
    while (true) {
      if (reachedAll(terminalOffsets, deadline)) {
        return List.copyOf(records);
      }
      for (ConsumerRecord<String, byte[]> record :
          consumer.poll(deadline.requireRemaining(POLL_INTERVAL))) {
        final long terminal = offsetsAfter.get(record.partition());
        if (record.offset() < terminal) {
          records.add(toObservedRecord(record));
        }
      }
    }
  }

  /** Polls once and appends matching records within the current observation range. */
  private void pollMatches(Predicate<ObservedRecord> matchesCommand, List<ObservedRecord> matches,
      Map<TopicPartition, Long> terminalEndOffsets, CommandDeadline deadline) {
    for (ConsumerRecord<String, byte[]> record :
        consumer.poll(deadline.requireRemaining(POLL_INTERVAL))) {
      if (terminalEndOffsets != null && record.offset()
          >= terminalEndOffsets.get(new TopicPartition(topic, record.partition()))) {
        continue;
      }
      final var observed = toObservedRecord(record);
      if (matchesCommand.test(observed)) {
        matches.add(observed);
      }
    }
  }

  /** Converts a consumed Kafka record to its immutable observed representation. */
  private static ObservedRecord toObservedRecord(
      ConsumerRecord<String, byte[]> record) {
    final byte[] value =
        Objects.requireNonNull(
            record.value(),
            "matching record value is required");

    return new ObservedRecord(
        record.partition(),
        record.offset(),
        record.timestamp(),
        record.key(),
        new Bytes(value));
  }

  /** Assigns all expected partitions and seeks to the supplied observation boundary. */
  private void seekToBoundary(Map<Integer, Long> offsetsBefore, CommandDeadline deadline) {
    requireCompleteBoundary(offsetsBefore, "offset");
    final var beginnings = consumer.beginningOffsets(partitions,
        deadline.requireRemaining(METADATA_TIMEOUT));

    consumer.assign(partitions);

    for (TopicPartition partition : partitions) {
      final Long offset = offsetsBefore.get(partition.partition());

      if (offset < beginnings.get(partition)) {
        throw new IllegalStateException("Kafka observation history was lost for partition "
            + partition.partition());
      }

      consumer.seek(partition, offset);
    }
  }

  private void requireCompleteBoundary(Map<Integer, Long> offsets, String name) {
    if (offsets.size() != expectedPartitions) {
      throw new IllegalArgumentException(name + " boundary must cover all "
          + expectedPartitions + " partitions");
    }
    for (TopicPartition partition : partitions) {
      final Long offset = offsets.get(partition.partition());
      if (offset == null || offset < 0) {
        throw new IllegalArgumentException(
            "missing or invalid " + name + " offset for partition " + partition.partition());
      }
    }
  }

  /** Returns whether every assigned partition reached its frozen terminal end offset. */
  private boolean reachedAll(
      Map<TopicPartition, Long> terminalEndOffsets, CommandDeadline deadline) {
    for (TopicPartition partition : partitions) {
      final long offset = consumer.position(partition,
          deadline.requireRemaining(METADATA_TIMEOUT));
      if (offset < terminalEndOffsets.get(partition)) {
        return false;
      }
    }

    return true;
  }

  /** Requires a non-blank text value. */
  private static String requireText(String value, String field) {
    if (value == null || value.isBlank()) {
      throw new IllegalArgumentException(field + " is required");
    }

    return value;
  }

  /** Closes the Kafka consumer within the configured shutdown timeout. */
  @Override
  public void close() {
    final Duration timeout = commandDeadline == null
        ? CLOSE_TIMEOUT : commandDeadline.closeTimeout(CLOSE_TIMEOUT);
    consumer.close(CloseOptions.timeout(timeout));
  }

  /** Kafka topic and expected partition topology profile for observation. */
  record TopicTarget(String topic, MatchingTopologyProfile profile) {
    TopicTarget {
      topic = requireText(topic, "topic");
      Objects.requireNonNull(profile, "profile is required");
    }
  }

  /** Caps every blocking command-observer operation to the same monotonic deadline. */
  static final class CommandDeadline {
    private final long deadlineNanos;
    private final LongSupplier clock;

    CommandDeadline(long deadlineNanos, LongSupplier clock) {
      this.deadlineNanos = deadlineNanos;
      this.clock = Objects.requireNonNull(clock, "clock");
    }

    static Duration bounded(CommandDeadline deadline, Duration maximum) {
      return deadline == null ? maximum : deadline.requireRemaining(maximum);
    }

    Duration requireRemaining(Duration maximum) {
      final long remaining = deadlineNanos - clock.getAsLong();
      if (remaining <= 0L) {
        throw new IllegalStateException("Kafka command observation deadline expired");
      }
      return Duration.ofNanos(Math.min(maximum.toNanos(), remaining));
    }

    Duration closeTimeout(Duration maximum) {
      final long remaining = deadlineNanos - clock.getAsLong();
      return Duration.ofNanos(Math.max(0L, Math.min(maximum.toNanos(), remaining)));
    }
  }
}
