package com.simplematch.tools.riskmatchinge2e;

import com.simplematch.proto.v1.CancellationReason;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import tools.jackson.databind.ObjectMapper;

/** Controlled redelivery of one observed cancellation; this is not natural Matching replay. */
public final class MatchingEventRedeliveryMain {
  private MatchingEventRedeliveryMain() {}

  /** Reads, republishes and independently observes exact bytes under one deadline. */
  public static void main(String[] args) throws Exception {
    final var arguments = MatchingEventObservationMain.ObservationArguments.parse(args);
    final var consumer = new KafkaConsumer<byte[], byte[]>(
        MatchingEventObservationMain.consumerProperties(arguments));
    final var producer = new KafkaProducer<byte[], byte[]>(producerProperties(arguments));
    final Map<String, Object> evidence;
    try {
      evidence = redeliver(arguments, consumer, producer);
    } finally {
      producer.close(Duration.ofSeconds(5));
      consumer.close(CloseOptions.timeout(Duration.ofSeconds(5)));
    }
    final var output = System.out;
    output.write((new ObjectMapper().writeValueAsString(evidence) + "\n")
        .getBytes(StandardCharsets.UTF_8));
    if (output.checkError()) {
      throw new IOException("Could not emit the Matching redelivery observation");
    }
  }

  /** Kafka interfaces are the external test seam; acknowledgements alone are not evidence. */
  static Map<String, Object> redeliver(MatchingEventObservationMain.ObservationArguments arguments,
      Consumer<byte[], byte[]> consumer, Producer<byte[], byte[]> producer) throws Exception {
    final var source = arguments.source();
    if (!"matching.events".equals(source.topic())) {
      throw new IllegalArgumentException("controlled redelivery is restricted to matching.events");
    }
    final long deadline = System.nanoTime() + arguments.timeout().toNanos();
    final TopicPartition partition = new TopicPartition(source.topic(), source.partition());
    consumer.assign(List.of(partition));
    final var original = readExact(consumer, partition, source.startOffset(), deadline);
    final var observation = requireCancellation(original, arguments);
    final var repeatedRecord = new ProducerRecord<>(source.topic(), source.partition(),
        original.key(), original.value(), original.headers());
    final var published = producer.send(repeatedRecord)
        .get(remainingNanos(deadline), TimeUnit.NANOSECONDS);
    requireNewPhysicalRecord(original, published);
    final var repeated = readExact(consumer, partition, published.offset(), deadline);
    if (!Arrays.equals(original.key(), repeated.key())
        || !Arrays.equals(original.value(), repeated.value())
        || !Arrays.equals(original.headers().toArray(), repeated.headers().toArray())) {
      throw new IllegalStateException("independently read redelivery contains conflicting bytes");
    }
    return Map.of("eventId", observation.event().eventId(), "observedOffset", repeated.offset());
  }

  private static MatchingEventObservationMain.Observation requireCancellation(
      ConsumerRecord<byte[], byte[]> original,
      MatchingEventObservationMain.ObservationArguments arguments) {
    final var observation = MatchingEventObservationMain.matchingObservation(original, arguments);
    if (observation == null
        || !"MATCHING_EVENT_TYPE_ORDER_CANCELLED".equals(observation.event().eventType())
        || observation.terminalOrder() == null
        || !CancellationReason.CANCELLATION_REASON_USER_REQUEST.name().equals(
            observation.terminalOrder().reason()) || original.key() == null) {
      throw new IllegalStateException("original record is not the correlated user cancellation");
    }
    return observation;
  }

  private static void requireNewPhysicalRecord(
      ConsumerRecord<byte[], byte[]> original, RecordMetadata published) {
    if (!published.topic().equals(original.topic())
        || published.partition() != original.partition()
        || published.offset() <= original.offset()) {
      throw new IllegalStateException("redelivery did not create a new same-partition record");
    }
  }

  private static ConsumerRecord<byte[], byte[]> readExact(Consumer<byte[], byte[]> consumer,
      TopicPartition partition, long offset, long deadline) {
    consumer.seek(partition, offset);
    while (System.nanoTime() < deadline) {
      final Duration wait = Duration.ofNanos(Math.min(remainingNanos(deadline), 250_000_000));
      for (var record : consumer.poll(wait).records(partition)) {
        if (record.offset() == offset) {
          return record;
        }
        if (record.offset() > offset) {
          throw new IllegalStateException("requested physical event offset was not observed");
        }
      }
    }
    throw new IllegalStateException("exact physical event observation exceeded its deadline");
  }

  private static long remainingNanos(long deadline) {
    final long remaining = deadline - System.nanoTime();
    if (remaining <= 0) {
      throw new IllegalStateException("controlled redelivery exceeded its single deadline");
    }
    return remaining;
  }

  private static Properties producerProperties(
      MatchingEventObservationMain.ObservationArguments arguments) {
    final Properties properties = new Properties();
    properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, arguments.source().bootstrap());
    properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
    properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
    properties.put(ProducerConfig.ACKS_CONFIG, "all");
    properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
    properties.put(ProducerConfig.MAX_BLOCK_MS_CONFIG,
        Math.min(arguments.timeout().toMillis(), 10_000));
    properties.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 10_000);
    properties.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 30_000);
    return properties;
  }
}
