package com.simplematch.accountservice.kafka;

import com.simplematch.config.delivery.KafkaMatchingReadCursor;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.testcontainers.kafka.KafkaContainer;

/**
 * Supplies actual visible records to Account's direct PostgreSQL transaction tests.
 *
 * <p>One Testcontainers-managed broker serves the test JVM, with a separate topic for each test.
 * Testcontainers removes the broker and its topics when the JVM exits.
 */
public final class AccountMatchingTestSource implements AutoCloseable {
  private final Map<String, Object> properties = Map.of(
      "bootstrap.servers", bootstrapServers());
  private final String topic = "matching.events." + UUID.randomUUID();
  private final KafkaConsumer<byte[], byte[]> consumer;
  private final KafkaMatchingReadCursor cursor;

  /** Creates a separate topic and pins the real assignment to the supplied Account checkpoint. */
  public AccountMatchingTestSource(KafkaMatchingReadCursor.CheckpointAccess checkpoints)
      throws Exception {
    try (var admin = Admin.create(properties)) {
      admin.createTopics(List.of(new NewTopic(topic, 5, (short) 1)))
          .all().get(30, TimeUnit.SECONDS);
    }
    consumer = new KafkaConsumer<>(Map.of(
        "bootstrap.servers", bootstrapServers(),
        "group.id", UUID.randomUUID().toString(),
        "enable.auto.commit", false, "isolation.level", "read_committed",
        "auto.offset.reset", "none"), new ByteArrayDeserializer(), new ByteArrayDeserializer());
    cursor =
        new KafkaMatchingReadCursor(
            properties, new KafkaMatchingReadCursor.SourceTopic(topic, 5), checkpoints);
    try {
      final var partition = new TopicPartition(topic, 0);
      consumer.assign(List.of(partition));
      cursor.onPartitionsAssigned(consumer, List.of(partition));
    } catch (RuntimeException | Error failure) {
      consumer.close();
      throw failure;
    }
  }

  static String bootstrapServers() {
    return Broker.CONTAINER.getBootstrapServers();
  }

  /** Publishes and reads one record at the verified source's next visible position. */
  public ConsumerRecord<byte[], byte[]> read(byte[] key, byte[] payload) throws Exception {
    try (var producer = new KafkaProducer<>(properties,
        new ByteArraySerializer(), new ByteArraySerializer())) {
      producer.send(new ProducerRecord<>(topic, 0, key, payload)).get(10, TimeUnit.SECONDS);
    }
    return readNext();
  }

  /** Reads the next broker delivery without publishing another record. */
  ConsumerRecord<byte[], byte[]> readNext() {
    final long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
    while (System.nanoTime() < deadline) {
      final var records = consumer.poll(Duration.ofMillis(100));
      if (!records.isEmpty()) {
        return records.iterator().next();
      }
    }
    throw new AssertionError("Account test source did not deliver the published record");
  }

  /** Returns the native consumer which owns the verified assignment. */
  public KafkaConsumer<byte[], byte[]> consumer() {
    return consumer;
  }

  /** Returns the production cursor, allowing the test to use its real read authority. */
  public KafkaMatchingReadCursor cursor() {
    return cursor;
  }

  @Override
  public void close() {
    consumer.close();
  }

  private static final class Broker {
    private static final KafkaContainer CONTAINER = start();

    private Broker() {}

    private static KafkaContainer start() {
      final var kafka = new KafkaContainer("apache/kafka:4.4.0")
          .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
          .withEnv("KAFKA_HEAP_OPTS", "-Xms256m -Xmx512m")
          .withStartupTimeout(Duration.ofSeconds(90))
          .withLabel("simplematch.test", "account-verified-source");
      try {
        kafka.start();
        return kafka;
      } catch (RuntimeException | Error failure) {
        try {
          kafka.close();
        } catch (RuntimeException cleanupFailure) {
          failure.addSuppressed(cleanupFailure);
        }
        throw failure;
      }
    }
  }
}
