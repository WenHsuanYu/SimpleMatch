package com.simplematch.tools.dependencies;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.ByteString;
import com.simplematch.contracts.marketdata.runtime.v1.MarketDataSnapshot;
import com.simplematch.tools.dependencies.MarketDataCdcPublication.Intent;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.utils.Utils;

/** Audits every physical record against independently read immutable committed intents. */
final class MarketDataCdcAudit {
  private final Map<String, Intent> intents;
  private final Map<String, Position> lastSeen = new HashMap<>();
  private final Map<String, Long> sequences = new HashMap<>();
  private final Map<TopicPartition, Long> nextOffsets = new HashMap<>();
  private final List<JsonNode> observations = new ArrayList<>();
  private final ObjectMapper mapper = new ObjectMapper();

  MarketDataCdcAudit(Map<String, Intent> intents) {
    this.intents = new HashMap<>(intents);
  }

  void extend(Map<String, Intent> committed) {
    intents.forEach((id, intent) -> assertEquals(intent, committed.get(id), id));
    intents.putAll(committed);
  }

  void accept(ConsumerRecord<byte[], byte[]> record, boolean recovering) throws Exception {
    final var snapshot = MarketDataSnapshot.parseFrom(record.value());
    final Intent intent = intents.get(snapshot.getEventId());
    assertNotNull(intent, "Unexpected logical event " + snapshot.getEventId());
    verifyRecord(record, intent);
    final var position = new TopicPartition(record.topic(), record.partition());
    assertEquals(nextOffsets.getOrDefault(position, 0L).longValue(), record.offset(),
        "Missing or repeated physical Kafka position: " + position);
    final boolean first = !lastSeen.containsKey(snapshot.getEventId());
    final long previous = sequences.getOrDefault(intent.key(), 0L);
    if (first) {
      if (!recovering) {
        assertEquals(previous + 1, snapshot.getInstrumentSequence(), intent.key());
      }
      sequences.put(intent.key(), Math.max(previous, snapshot.getInstrumentSequence()));
    }
    lastSeen.put(snapshot.getEventId(), new Position(position, record.offset()));
    nextOffsets.put(position, record.offset() + 1);
    observations.add(
        mapper.createObjectNode()
            .put("event_id", snapshot.getEventId())
            .put("source_matching_event_id", snapshot.getSourceMatchingEventId())
            .put("key", intent.key())
            .put("partition", record.partition())
            .put("offset", record.offset())
            .put("source_partition", snapshot.getSourcePartitionId())
            .put("source_offset", snapshot.getSourceKafkaOffset())
            .put("sequence", snapshot.getInstrumentSequence())
            .put("generated_at_unix_ms", snapshot.getGeneratedAtUnixMs())
            .put("payload_hex", hex(record.value()))
            .put("id_header_hex", hex(record.headers().lastHeader("id").value()))
            .put("first_delivery", first)
            .put("recovering", recovering)
            .put("stale", snapshot.getInstrumentSequence() < previous));
  }

  boolean complete() {
    return lastSeen.keySet().equals(intents.keySet());
  }

  void requireComplete() {
    assertEquals(intents.keySet(), lastSeen.keySet(), "Not every committed intent reached Kafka");
  }

  boolean coversSince(Map<TopicPartition, Long> boundary) {
    return coveredSince(boundary).equals(intents.keySet());
  }

  void requireCoverageSince(Map<TopicPartition, Long> boundary) {
    assertEquals(intents.keySet(), coveredSince(boundary),
        "New capture did not deliver every retained intent");
  }

  private Set<String> coveredSince(Map<TopicPartition, Long> boundary) {
    return lastSeen.entrySet().stream()
        .filter(entry -> {
          final var position = entry.getValue();
          final Long start = boundary.get(position.partition());
          assertNotNull(start, "Missing capture boundary for " + position.partition());
          return position.offset() >= start;
        })
        .map(Map.Entry::getKey)
        .collect(Collectors.toUnmodifiableSet());
  }

  void requireBoundary(Map<TopicPartition, Long> endOffsets) {
    endOffsets.forEach((partition, end) ->
        assertEquals(end, nextOffsets.getOrDefault(partition, 0L), partition.toString()));
  }

  List<JsonNode> observations() {
    return List.copyOf(observations);
  }

  private void verifyRecord(ConsumerRecord<byte[], byte[]> record, Intent intent) {
    final byte[] key = intent.key().getBytes(StandardCharsets.UTF_8);
    assertEquals(intent.topic(), record.topic());
    assertArrayEquals(key, record.key());
    assertEquals(Utils.toPositive(Utils.murmur2(key)) % 15, record.partition());
    assertEquals(intent.payload(), ByteString.copyFrom(record.value()));
    final var idHeader = record.headers().lastHeader("id");
    assertNotNull(idHeader, "Event Router omitted its event identity header");
    assertArrayEquals(
        Base64.getEncoder().encode(intent.eventId().toByteArray()), idHeader.value());
  }

  private String hex(byte[] bytes) {
    return HexFormat.of().formatHex(bytes);
  }

  private record Position(TopicPartition partition, long offset) {}
}
