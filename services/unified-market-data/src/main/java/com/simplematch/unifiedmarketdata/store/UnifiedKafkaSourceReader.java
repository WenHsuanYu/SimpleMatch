package com.simplematch.unifiedmarketdata.store;

import com.google.protobuf.InvalidProtocolBufferException;
import com.simplematch.unifiedmarketdata.store.JdbcUnifiedSourceLedger.Generation;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import javax.sql.DataSource;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

/**
 * Single-threaded Kafka source reader with retained-history proof and PostgreSQL-first progress.
 *
 * <p>Only the calling thread may start, poll or close this reader. Any delivery or source-proof
 * failure is terminal: close this reader and cold-verify before constructing another.
 */
public final class UnifiedKafkaSourceReader implements AutoCloseable {
  private static final String EVENTS = "matching.events";
  private static final int PARTITIONS = 5;

  private final String bootstrap;
  private final DataSource database;
  private final Generation generation;
  private final Duration proofTimeout;
  private final KafkaConsumer<byte[], byte[]> consumer;
  private final UnifiedSourceDelivery delivery;
  private final UnifiedSnapshotSubscriptions subscriptions;
  private final long[] nextVisibleFrom = new long[PARTITIONS];
  private boolean started;
  private boolean failed;
  private boolean verifiedAssignment;
  private boolean prepared;
  private List<ConsumerRecord<byte[], byte[]>> pendingRecords = List.of();

  /** Constructs an isolated manual-ACK consumer; no source state is trusted until assignment. */
  public UnifiedKafkaSourceReader(String bootstrap, String groupId, DataSource database,
      Generation generation, Duration proofTimeout, UnifiedSnapshotSubscriptions subscriptions) {
    this.bootstrap = Objects.requireNonNull(bootstrap, "Kafka bootstrap");
    this.database = Objects.requireNonNull(database, "PostgreSQL source owner");
    this.generation = Objects.requireNonNull(generation, "pinned generation");
    this.proofTimeout = Objects.requireNonNull(proofTimeout, "source proof timeout");
    this.subscriptions = Objects.requireNonNull(subscriptions, "snapshot subscriptions");
    if (bootstrap.isBlank() || Objects.requireNonNull(groupId, "group ID").isBlank()
        || proofTimeout.isZero() || proofTimeout.isNegative()) {
      throw new IllegalArgumentException("Kafka source connection and proof timeout are required");
    }
    consumer = new KafkaConsumer<>(Map.of(
        ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
        ConsumerConfig.GROUP_ID_CONFIG, groupId,
        ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
        ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
        ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false",
        ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, "false",
        ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none",
        ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed",
        ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "50"));
    delivery = new UnifiedSourceDelivery(database, generation, new UnifiedBookApplication());
  }

  /** Joins the consumer group; each assignment verifies retained Kafka/PG identity before seek. */
  public void start() {
    if (started || failed) {
      throw new IllegalStateException("Kafka source reader cannot be started twice");
    }
    started = true;
    consumer.subscribe(List.of(EVENTS), new ConsumerRebalanceListener() {
      @Override
      public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
        if (verifiedAssignment && !partitions.isEmpty()) {
          verifiedAssignment = false;
          failed = true;
          subscriptions.fail(new IllegalStateException(
              "Unified source partition ownership was revoked; restart and reverify"));
        }
      }

      @Override
      public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
        try {
          seekVerifiedAssignment(partitions);
        } catch (SQLException sqlFailure) {
          throw new IllegalStateException("Cannot prove PostgreSQL source on assignment",
              sqlFailure);
        }
      }
    });
  }

  private void seekVerifiedAssignment(Collection<TopicPartition> partitions)
      throws SQLException {
    requireExclusiveAssignment(partitions);
    final var pinned = new KafkaRetainedHistoryVerifier()
        .verifyAssignment(bootstrap, database, proofTimeout);
    if (!generation.equals(pinned.boundary().generation())) {
      throw new IllegalStateException("Kafka assignment belongs to a stale generation");
    }
    for (var partition : partitions) {
      final int id = partition.partition();
      nextVisibleFrom[id] = pinned.checkpoint(id).expectedNextOffset();
      consumer.seek(partition, nextVisibleFrom[id]);
    }
    verifiedAssignment = true;
  }

  private static void requireExclusiveAssignment(
      Collection<TopicPartition> partitions) {
    if (partitions.size() != PARTITIONS) {
      throw new IllegalStateException(
          "Unified runtime requires exclusive five-partition ownership");
    }
    for (int id = 0; id < PARTITIONS; id++) {
      if (!partitions.contains(new TopicPartition(EVENTS, id))) {
        throw new IllegalStateException("Unified source assignment is missing a partition");
      }
    }
  }

  /** True only after all five partitions have passed the retained-history proof. */
  boolean hasVerifiedAssignment() {
    return verifiedAssignment && !failed;
  }

  /** Kafka's documented thread-safe wakeup; the poll thread still owns close. */
  void requestStop() {
    consumer.wakeup();
  }

  /**
   * Joins and verifies the complete source without applying any records or committing offsets.
   * Retains the first bounded Kafka batch until the authenticated listener has started.
   *
   * @return true once five-partition source ownership is verified and the first batch is safe
   */
  boolean prepareVerifiedAssignment(Duration timeout) {
    requireActiveReader();
    Objects.requireNonNull(timeout, "poll timeout");
    if (prepared) {
      return true;
    }
    try {
      return stageVerifiedBatch(consumer.poll(timeout));
    } catch (RuntimeException failure) {
      failed = true;
      subscriptions.fail(failure);
      throw failure;
    }
  }

  private boolean stageVerifiedBatch(ConsumerRecords<byte[], byte[]> observed) {
    if (failed) {
      throw new IllegalStateException("Unified source assignment was revoked");
    }
    if (!hasVerifiedAssignment()) {
      if (!observed.isEmpty()) {
        throw new IllegalStateException("Kafka returned records before source verification");
      }
      return false;
    }
    final var retained = new ArrayList<ConsumerRecord<byte[], byte[]>>(observed.count());
    observed.forEach(retained::add);
    pendingRecords = List.copyOf(retained);
    prepared = true;
    return true;
  }

  private void requireActiveReader() {
    if (!started || failed) {
      throw new IllegalStateException("Kafka source reader requires a valid assignment");
    }
  }

  /**
   * Applies each record in a caller-owned PG transaction, then commits only its Kafka offset.
   *
   * @return number of successfully processed records; zero is an ordinary empty poll
   */
  public int pollAndApply(Duration timeout) throws SQLException, InvalidProtocolBufferException {
    requireActiveReader();
    Objects.requireNonNull(timeout, "poll timeout");
    try {
      int processed = 0;
      final var staged = pendingRecords;
      pendingRecords = List.of();
      final Iterable<ConsumerRecord<byte[], byte[]>> records =
          staged.isEmpty() ? consumer.poll(timeout) : staged;
      if (failed) {
        throw new IllegalStateException("Unified source assignment was revoked");
      }
      for (var record : records) {
        final var partition = new TopicPartition(record.topic(), record.partition());
        if (!hasVerifiedAssignment() || !EVENTS.equals(record.topic())
            || record.partition() < 0 || record.partition() >= PARTITIONS) {
          throw new IllegalStateException("Kafka record lacks a verified source assignment");
        }
        final int id = record.partition();
        delivery.deliver(record, nextVisibleFrom[id], subscriptions::publish,
            () -> consumer.commitSync(
                Map.of(partition, new OffsetAndMetadata(Math.addExact(record.offset(), 1L)))));
        nextVisibleFrom[id] = Math.addExact(record.offset(), 1L);
        // Publication is attempted after PG commit and before Kafka ACK.
        // No gRPC client callback runs on the Kafka consumer or PG transaction thread.
        processed++;
      }
      return processed;
    } catch (SQLException | InvalidProtocolBufferException | RuntimeException failure) {
      failed = true;
      // PG may already have committed even when the Kafka offset commit fails.
      // A running public stream must not stay silently stale: terminate every
      // subscription so clients bootstrap from durable PG after a fresh source restart.
      subscriptions.fail(failure);
      throw failure;
    }
  }

  @Override
  public void close() {
    try {
      consumer.close();
    } finally {
      subscriptions.close();
    }
  }
}
