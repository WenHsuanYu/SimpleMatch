package com.simplematch.tools.riskmatchinge2e;

import com.google.protobuf.InvalidProtocolBufferException;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventTransportValidator;
import com.simplematch.tools.riskmatchinge2e.KafkaObservationSession.RawEventPage;
import com.simplematch.tools.riskmatchinge2e.KafkaObservationSession.RawEventPageRequest;
import com.simplematch.tools.riskmatchinge2e.KafkaObservationSession.RawEventRecord;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Properties;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

/** Reads bounded physical Matching Event pages with an independent raw-byte Kafka consumer. */
final class MatchingEventsSourcePageReader {
  private static final String TOPIC = "matching.events";
  private static final int LOCAL_PARTITIONS = KafkaObservationSession.LOCAL_PARTITION_COUNT;
  private static final int MAX_PAGE_RECORDS = 128;
  private static final int MAX_RECORD_BYTES = 1_048_576;
  private static final Duration PAGE_TIMEOUT = Duration.ofSeconds(8);
  private static final Duration PAGE_POLL = Duration.ofMillis(250);

  private final String bootstrapServers;
  private final String topic;
  private final int partitionCount;
  private final Duration metadataTimeout;

  MatchingEventsSourcePageReader(
      String bootstrapServers, String topic, int partitionCount, int queryTimeoutMillis) {
    this.bootstrapServers = Objects.requireNonNull(bootstrapServers, "bootstrap servers");
    this.topic = Objects.requireNonNull(topic, "event topic");
    this.partitionCount = partitionCount;
    metadataTimeout = Duration.ofMillis(queryTimeoutMillis);
  }

  RawEventPage read(RawEventPageRequest request) {
    Objects.requireNonNull(request, "page request is required");
    if (partitionCount != LOCAL_PARTITIONS || !TOPIC.equals(topic)) {
      throw new IllegalStateException(
          "physical source pages require the Local matching.events topic");
    }
    final TopicPartition partition = new TopicPartition(topic, request.partition());
    try (var consumer = new KafkaConsumer<byte[], byte[]>(consumerProperties())) {
      consumer.assign(List.of(partition));
      requireRetainedRange(consumer, partition, request.endOffset());
      consumer.seek(partition, request.startOffset());
      return collectPage(consumer, partition, request);
    }
  }

  private void requireRetainedRange(KafkaConsumer<byte[], byte[]> consumer,
      TopicPartition partition, long frozenEnd) {
    final var actualPartitions = consumer.partitionsFor(topic, metadataTimeout).stream()
        .map(info -> info.partition()).sorted().toList();
    if (!actualPartitions.equals(List.of(0, 1, 2, 3, 4))) {
      throw new IllegalStateException("matching.events partitions do not match Local topology");
    }
    final Long beginning = consumer.beginningOffsets(List.of(partition), metadataTimeout)
        .get(partition);
    if (beginning == null || beginning != 0L) {
      throw new IllegalStateException(
          "The observer did not get a beginning offset of 0 for matching.events");
    }
    final Long highWatermark = consumer.endOffsets(List.of(partition), metadataTimeout)
        .get(partition);
    if (highWatermark == null || frozenEnd > highWatermark) {
      throw new IllegalStateException(
          "The observer did not get an end offset that covers "
              + "the requested matching.events offset");
    }
  }

  private RawEventPage collectPage(KafkaConsumer<byte[], byte[]> consumer,
      TopicPartition partition, RawEventPageRequest request) {
    final long pageEnd = request.startOffset()
        + Math.min((long) request.maxRecords(), request.endOffset() - request.startOffset());
    final var records = new ArrayList<RawEventRecord>(request.maxRecords());
    long nextOffset = request.startOffset();
    final long deadline = System.nanoTime() + PAGE_TIMEOUT.toNanos();
    while (nextOffset < pageEnd) {
      final long remaining = deadline - System.nanoTime();
      if (remaining <= 0L) {
        throw new IllegalStateException(
            "The matching.events page did not reach the page boundary before the deadline");
      }
      final Duration poll = Duration.ofNanos(Math.min(PAGE_POLL.toNanos(), remaining));
      for (ConsumerRecord<byte[], byte[]> record : consumer.poll(poll)) {
        requirePosition(record, partition, nextOffset);
        records.add(rawRecord(record));
        nextOffset++;
        if (nextOffset == pageEnd) {
          break;
        }
      }
    }
    return new RawEventPage(topic, request.partition(), request.startOffset(),
        request.endOffset(), nextOffset, records);
  }

  private void requirePosition(ConsumerRecord<byte[], byte[]> record,
      TopicPartition partition, long expectedOffset) {
    if (!record.topic().equals(topic) || record.partition() != partition.partition()
        || record.offset() != expectedOffset) {
      throw new IllegalStateException(
          "The matching.events record topic, partition, or offset differs from "
              + "the requested source position");
    }
  }

  private static RawEventRecord rawRecord(ConsumerRecord<byte[], byte[]> record) {
    final byte[] key = record.key();
    final byte[] value = record.value();
    if (value == null || value.length > MAX_RECORD_BYTES) {
      throw new IllegalStateException(
          "The matching.events value is missing or exceeds 1048576 bytes");
    }
    try {
      final FinalMatchingEventEnvelope envelope = FinalMatchingEventEnvelope.parse(value);
      FinalMatchingEventTransportValidator.requireKafkaRecord(
          key, record.partition(), envelope, LOCAL_PARTITIONS);
      return new RawEventRecord(record.partition(), record.offset(),
          HexFormat.of().formatHex(key), envelope.eventIdHex(),
          envelope.payloadSha256Hex(), envelope.event().getSourceInputOffset());
    } catch (InvalidProtocolBufferException | IllegalArgumentException invalid) {
      throw new IllegalStateException(
          "Kafka record has an invalid payload or transport identity at "
          + record.partition() + "@" + record.offset(), invalid);
    }
  }

  private Properties consumerProperties() {
    final Properties properties = new Properties();
    properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
    properties.put(
        ConsumerConfig.GROUP_ID_CONFIG, "unified-physical-observer-" + UUID.randomUUID());
    properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
    properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");
    properties.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, "false");
    properties.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
    properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
    properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
    properties.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, MAX_PAGE_RECORDS);
    properties.put(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, MAX_RECORD_BYTES);
    properties.put(ConsumerConfig.FETCH_MAX_BYTES_CONFIG, MAX_RECORD_BYTES);
    return properties;
  }
}
