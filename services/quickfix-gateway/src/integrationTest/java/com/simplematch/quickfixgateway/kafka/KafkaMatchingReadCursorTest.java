package com.simplematch.quickfixgateway.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.simplematch.config.delivery.KafkaMatchingReadCursor;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;

/** Verifies that an old assignment cannot outlive the current source proof. */
@EmbeddedKafka(partitions = 5)
class KafkaMatchingReadCursorTest {
  @Test
  @Timeout(90)
  void unavailableAssignmentMetadataCannotRetainFormerProof(EmbeddedKafkaBroker broker) {
    final var partitions = createTopic(broker);
    final var cursor = cursor(broker, partitions, (topicId, ids) ->
        ids.stream().collect(Collectors.toUnmodifiableMap(id -> id, id -> 0L)));
    try (var former = consumer(broker, partitions)) {
      cursor.onPartitionsAssigned(former, partitions);
      assertThat(cursor.verifiedProgress()).isPresent();
      final Consumer<?, ?> unavailable = mock(Consumer.class);
      when(unavailable.assignment()).thenThrow(new IllegalStateException("fixture assignment"));
      assertThatThrownBy(() -> cursor.onPartitionsAssigned(unavailable, List.of()))
          .isInstanceOf(IllegalStateException.class);
      assertThat(cursor.verifiedProgress()).isEmpty();
    }
  }

  @Test
  @Timeout(90)
  void unassignedPartitionTruncationPreventsSourcePin(EmbeddedKafkaBroker broker)
      throws Exception {
    final var partitions = createTopic(broker);
    final var truncated = partitions.getLast();
    final var properties = Map.<String, Object>of("bootstrap.servers", broker.getBrokersAsString());
    try (var producer = new KafkaProducer<>(properties,
        new ByteArraySerializer(), new ByteArraySerializer());
        var admin = Admin.create(properties)) {
      producer.send(new ProducerRecord<>(truncated.topic(), truncated.partition(),
          new byte[0], new byte[0])).get(10, TimeUnit.SECONDS);
      admin.deleteRecords(Map.of(truncated, RecordsToDelete.beforeOffset(1L)))
          .all().get(10, TimeUnit.SECONDS);
    }
    final var pinned = new AtomicBoolean();
    final var cursor = cursor(broker, partitions, (topicId, ids) -> {
      pinned.set(true);
      return ids.stream().collect(Collectors.toUnmodifiableMap(id -> id, id -> 0L));
    });
    final var assigned = List.of(partitions.getFirst());
    try (var reader = consumer(broker, assigned)) {
      assertThat(reader.beginningOffsets(List.of(truncated))).containsEntry(truncated, 1L);
      assertThatThrownBy(() -> cursor.onPartitionsAssigned(reader, assigned))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("prefix was truncated");
      assertThat(pinned).isFalse();
    }
  }

  @Test
  @Timeout(90)
  void failedReassignmentInvalidatesFormerOwnersProof(EmbeddedKafkaBroker broker) {
    final var partitions = createTopic(broker);
    final var fail = new AtomicBoolean();
    final var cursor = cursor(broker, partitions, (topicId, ids) -> {
      if (fail.get()) {
        throw new IllegalStateException("fixture checkpoint unavailable");
      }
      return ids.stream().collect(Collectors.toUnmodifiableMap(id -> id, id -> 0L));
    });
    try (var former = consumer(broker, partitions);
        var replacement = consumer(broker, partitions)) {
      cursor.onPartitionsAssigned(former, partitions);
      assertThat(cursor.verifiedProgress()).isPresent();
      fail.set(true);

      assertThatThrownBy(() -> cursor.onPartitionsAssigned(replacement, partitions))
          .isInstanceOf(IllegalStateException.class);
      assertThat(cursor.verifiedProgress()).isEmpty();
    }
  }

  @Test
  @Timeout(90)
  void lateVerificationCannotRepublishSupersededAssignment(EmbeddedKafkaBroker broker)
      throws Exception {
    final var partitions = createTopic(broker);
    final var started = new CountDownLatch(1);
    final var release = new CountDownLatch(1);
    final var attempts = new AtomicInteger();
    final var cursor = cursor(broker, partitions, (topicId, ids) -> {
      if (attempts.getAndIncrement() == 0) {
        started.countDown();
        try {
          if (!release.await(30, TimeUnit.SECONDS)) {
            throw new IllegalStateException("fixture verification was not released");
          }
        } catch (InterruptedException failure) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException(failure);
        }
      }
      return ids.stream().collect(Collectors.toUnmodifiableMap(id -> id, id -> 0L));
    });
    try (var former = consumer(broker, partitions);
        var replacement = consumer(broker, partitions);
        var executor = Executors.newSingleThreadExecutor()) {
      final var pending = executor.submit(() -> cursor.onPartitionsAssigned(former, partitions));
      try {
        assertThat(started.await(30, TimeUnit.SECONDS)).isTrue();
        assertThat(cursor.verifiedProgress()).isEmpty();
        cursor.onPartitionsAssigned(replacement, partitions);
        assertThat(cursor.verifiedProgress()).isPresent();
      } finally {
        release.countDown();
      }
      assertThatThrownBy(() -> pending.get(30, TimeUnit.SECONDS))
          .hasCauseInstanceOf(IllegalStateException.class);
      final var record = new ConsumerRecord<>(partitions.getFirst().topic(), 0, 0L,
          new byte[0], new byte[0]);
      assertThat(cursor.positionFor(replacement, record).expectedNextOffset()).isZero();
      assertThatThrownBy(() -> cursor.positionFor(former, record))
          .isInstanceOf(IllegalStateException.class);
    }
  }

  @Test
  @Timeout(90)
  void equalButDistinctConsumersCannotReadOrRevokeEachOthersAuthority(
      EmbeddedKafkaBroker broker) {
    final var partitions = createTopic(broker);
    final var cursor = cursor(broker, partitions, (topicId, ids) ->
        ids.stream().collect(Collectors.toUnmodifiableMap(id -> id, id -> 0L)));
    try (var owner = new EqualByValueConsumer();
        var other = new EqualByValueConsumer()) {
      final var zeroOffsets = partitions.stream()
          .collect(Collectors.toUnmodifiableMap(partition -> partition, ignored -> 0L));
      owner.assign(partitions);
      owner.updateBeginningOffsets(zeroOffsets);
      owner.updateEndOffsets(zeroOffsets);
      cursor.onPartitionsAssigned(owner, partitions);
      assertThat(cursor.verifiedProgress()).isPresent();
      assertThat(owner).isEqualTo(other).isNotSameAs(other);
      final var record = new ConsumerRecord<>(partitions.getFirst().topic(), 0, 0L,
          new byte[0], new byte[0]);
      assertThatThrownBy(() -> cursor.positionFor(other, record))
          .isInstanceOf(IllegalStateException.class);
      assertThat(cursor.positionFor(owner, record).expectedNextOffset()).isZero();
      cursor.invalidate(other);
      assertThat(cursor.verifiedProgress()).isPresent();
      cursor.invalidate(owner);
      assertThat(cursor.verifiedProgress()).isEmpty();
    }
  }

  /** Deliberately equal consumers model wrappers that must never share ownership. */
  private static final class EqualByValueConsumer extends MockConsumer<byte[], byte[]> {
    private EqualByValueConsumer() {
      super("none");
    }

    @Override
    public boolean equals(Object other) {
      return other instanceof EqualByValueConsumer;
    }

    @Override
    public int hashCode() {
      return 1;
    }
  }

  private static List<TopicPartition> createTopic(EmbeddedKafkaBroker broker) {
    final String topic = "matching.events." + UUID.randomUUID();
    broker.addTopics(new NewTopic(topic, 5, (short) 1));
    return IntStream.range(0, 5).mapToObj(id -> new TopicPartition(topic, id)).toList();
  }

  private static KafkaMatchingReadCursor cursor(EmbeddedKafkaBroker broker,
      List<TopicPartition> assigned, KafkaMatchingReadCursor.CheckpointAccess checkpoints) {
    return new KafkaMatchingReadCursor(
        Map.of("bootstrap.servers", broker.getBrokersAsString()),
        new KafkaMatchingReadCursor.SourceTopic(assigned.getFirst().topic(), 5),
        checkpoints);
  }

  private static KafkaConsumer<byte[], byte[]> consumer(EmbeddedKafkaBroker broker,
      List<TopicPartition> assigned) {
    final var consumer = new KafkaConsumer<byte[], byte[]>(Map.of(
        "bootstrap.servers", broker.getBrokersAsString(), "enable.auto.commit", false,
        "isolation.level", "read_committed", "auto.offset.reset", "none"),
        new ByteArrayDeserializer(), new ByteArrayDeserializer());
    consumer.assign(assigned);
    return consumer;
  }
}
