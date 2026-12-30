package com.simplematch.marketdata.store;

import com.google.protobuf.InvalidProtocolBufferException;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import io.micrometer.observation.transport.ReceiverContext;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;

/**
 * Single-threaded Kafka source reader with retained-history proof and PostgreSQL-first progress.
 *
 * <p>Only the calling thread may start, poll or close this reader. Any delivery or source-proof
 * failure is terminal: close this reader and cold-verify before constructing another. Extracts
 * W3C traceparent/baggage headers from each record into a Micrometer receiver Observation.
 */
public final class KafkaSourceReader implements AutoCloseable {
  private static final String EVENTS = "matching.events";

  private final MarketDataRuntime.Source source;
  private final DataSourceTransactionManager transactions;
  private final JdbcTransactionDeadline transactionDeadline;
  private final KafkaConsumer<byte[], byte[]> consumer;
  private final SourceDeliveryCoordinator delivery;
  private final SnapshotSubscriptionHub subscriptions;
  private final ObservationRegistry observationRegistry;
  private final long[] nextVisibleFrom;
  private boolean started;
  private boolean failed;
  private boolean verifiedAssignment;
  private boolean prepared;
  private List<ConsumerRecord<byte[], byte[]>> pendingRecords = List.of();

  /** Constructs an isolated manual-ACK consumer with default DB deadlines and no-op telemetry. */
  public KafkaSourceReader(
      MarketDataRuntime.Source source,
      DataSourceTransactionManager transactions,
      SnapshotSubscriptionHub subscriptions) {
    this(builder(source, transactions, subscriptions));
  }

  private KafkaSourceReader(Builder builder) {
    this.source = builder.source;
    this.transactions = builder.transactions;
    this.transactionDeadline = builder.transactionDeadline;
    this.subscriptions = builder.subscriptions;
    this.observationRegistry = builder.observationRegistry;
    nextVisibleFrom = new long[source.generation().partitionCount()];
    consumer = new KafkaConsumer<>(Map.of(
        ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, source.bootstrap(),
        ConsumerConfig.GROUP_ID_CONFIG, source.groupId(),
        ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
        ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
        ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false",
        ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, "false",
        ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none",
        ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed",
        ConsumerConfig.MAX_POLL_RECORDS_CONFIG,
        Integer.toString(source.polling().maxPollRecords())));
    delivery = new SourceDeliveryCoordinator(
        transactions, source.generation(), new BookProjectionService(), transactionDeadline);
  }

  /** Starts a builder with all mandatory Kafka source-reader collaborators. */
  static Builder builder(
      MarketDataRuntime.Source source,
      DataSourceTransactionManager transactions,
      SnapshotSubscriptionHub subscriptions) {
    return new Builder(source, transactions, subscriptions);
  }

  /** Builder allowing optional transaction deadline and observation registry overrides. */
  static final class Builder {
    private final MarketDataRuntime.Source source;
    private final DataSourceTransactionManager transactions;
    private final SnapshotSubscriptionHub subscriptions;
    private JdbcTransactionDeadline transactionDeadline = JdbcTransactionDeadline.DEFAULT;
    private ObservationRegistry observationRegistry = ObservationRegistry.NOOP;

    private Builder(
        MarketDataRuntime.Source source,
        DataSourceTransactionManager transactions,
        SnapshotSubscriptionHub subscriptions) {
      this.source = Objects.requireNonNull(source, "source");
      this.transactions = Objects.requireNonNull(transactions, "transactions");
      this.subscriptions = Objects.requireNonNull(subscriptions, "subscriptions");
    }

    Builder transactionDeadline(JdbcTransactionDeadline deadline) {
      this.transactionDeadline = Objects.requireNonNull(deadline, "transactionDeadline");
      return this;
    }

    Builder observationRegistry(ObservationRegistry registry) {
      this.observationRegistry = Objects.requireNonNull(registry, "observationRegistry");
      return this;
    }

    KafkaSourceReader build() {
      return new KafkaSourceReader(this);
    }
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
          subscriptions.failAll(new IllegalStateException(
              "Market Data source partition ownership was revoked; restart and reverify"));
        }
      }

      @Override
      public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
        seekVerifiedAssignment(partitions);
      }
    });
  }

  private void seekVerifiedAssignment(Collection<TopicPartition> partitions) {
    requireExclusiveAssignment(partitions);
    final var pinned = new KafkaRetainedHistoryVerifier(
        source.polling().verificationPollTimeout(), transactionDeadline.lockTimeout())
        .verifyAssignment(source.bootstrap(), transactions, source.proofTimeout());
    if (!source.generation().equals(pinned.boundary().generation())
        || !source.matchingImage().equals(pinned.boundary().matchingImageDigest())) {
      throw new IllegalStateException("Requested generation or Matching image is fenced");
    }
    for (var partition : partitions) {
      final int id = partition.partition();
      nextVisibleFrom[id] = pinned.checkpoint(id).expectedNextOffset();
      consumer.seek(partition, nextVisibleFrom[id]);
    }
    verifiedAssignment = true;
  }

  private void requireExclusiveAssignment(Collection<TopicPartition> partitions) {
    final int partitionCount = source.generation().partitionCount();
    if (partitions.size() != partitionCount) {
      throw new IllegalStateException(
          "Market Data runtime requires exclusive selected partition ownership");
    }
    for (int id = 0; id < partitionCount; id++) {
      if (!partitions.contains(new TopicPartition(EVENTS, id))) {
        throw new IllegalStateException("Market Data source assignment is missing a partition");
      }
    }
  }

  /** True only after all selected partitions have passed the retained-history proof. */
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
   * @return true once complete source ownership is verified and the first batch is safe
   */
  boolean prepareVerifiedAssignment(Duration timeout) {
    requireActiveReader();
    if (prepared) {
      return true;
    }
    try {
      return stageVerifiedBatch(consumer.poll(timeout));
    } catch (RuntimeException failure) {
      failed = true;
      subscriptions.failAll(failure);
      throw failure;
    }
  }

  private boolean stageVerifiedBatch(ConsumerRecords<byte[], byte[]> observed) {
    if (failed) {
      throw new IllegalStateException("Market Data source assignment was revoked");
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
  public int pollAndApply(Duration timeout) throws InvalidProtocolBufferException {
    requireActiveReader();
    try {
      int processed = 0;
      final var staged = pendingRecords;
      pendingRecords = List.of();
      final Iterable<ConsumerRecord<byte[], byte[]>> records =
          staged.isEmpty() ? consumer.poll(timeout) : staged;
      if (failed) {
        throw new IllegalStateException("Market Data source assignment was revoked");
      }
      final int partitionCount = source.generation().partitionCount();
      for (var record : records) {
        final var partition = new TopicPartition(record.topic(), record.partition());
        if (!hasVerifiedAssignment() || !EVENTS.equals(record.topic())
            || record.partition() < 0 || record.partition() >= partitionCount) {
          throw new IllegalStateException("Kafka record lacks a verified source assignment");
        }
        final int id = record.partition();
        deliverObserved(record, partition, id);
        nextVisibleFrom[id] = Math.addExact(record.offset(), 1L);
        // Publication is attempted after PG commit and before Kafka ACK.
        // No gRPC client callback runs on the Kafka consumer or PG transaction thread.
        processed++;
      }
      return processed;
    } catch (InvalidProtocolBufferException | RuntimeException failure) {
      failed = true;
      // PG may already have committed even when the Kafka offset commit fails.
      // A running public stream must not stay silently stale: terminate every
      // subscription so clients bootstrap from durable PG after a fresh source restart.
      subscriptions.failAll(failure);
      throw failure;
    }
  }

  private void deliverObserved(
      ConsumerRecord<byte[], byte[]> record, TopicPartition partition, int id)
      throws InvalidProtocolBufferException {
    final var context = new ReceiverContext<ConsumerRecord<byte[], byte[]>>(
        (carrier, key) -> {
          final Header header = carrier.headers().lastHeader(key);
          return header == null || header.value() == null
              ? null
              : new String(header.value(), StandardCharsets.UTF_8);
        });
    context.setCarrier(record);
    final Observation observation = Observation.createNotStarted(
            "market-data.kafka.consume", () -> context, observationRegistry)
        .lowCardinalityKeyValue("messaging.system", "kafka")
        .lowCardinalityKeyValue("messaging.destination.name", record.topic())
        .lowCardinalityKeyValue("messaging.destination.partition.id", Integer.toString(id))
        .highCardinalityKeyValue("messaging.kafka.message.offset", Long.toString(record.offset()))
        .start();
    try (Observation.Scope _ = observation.openScope()) {
      delivery.deliver(record, nextVisibleFrom[id], subscriptions::publish, () -> consumer.commitSync(
          Map.of(partition, new OffsetAndMetadata(Math.addExact(record.offset(), 1L)))));
    } catch (InvalidProtocolBufferException | RuntimeException failure) {
      observation.error(failure);
      throw failure;
    } finally {
      observation.stop();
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
