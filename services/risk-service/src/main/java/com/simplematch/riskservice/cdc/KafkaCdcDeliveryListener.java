package com.simplematch.riskservice.cdc;

import com.simplematch.config.delivery.DeliveryPosition;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;

/** Kafka adapter that correlates Debezium outbox records by their exact event metadata. */
public final class KafkaCdcDeliveryListener {
  private static final String EVENT_ID_HEADER = "id";
  private static final String EVENT_TYPE_HEADER = "eventType";
  private static final String HEADERS_JSON_HEADER = "headers_json";

  private final CdcDeliveryProgressStore store;
  private final Clock clock;

  /**
   * Creates the listener over the durable Risk delivery store.
   *
   * @param store durable Risk delivery observation store
   * @param clock clock used for observation timestamps
   */
  public KafkaCdcDeliveryListener(CdcDeliveryProgressStore store, Clock clock) {
    this.store = store;
    this.clock = clock;
  }

  /**
   * Persists one exact observation before acknowledging its Kafka offset.
   *
   * @param record delivered Kafka record carrying Debezium outbox metadata
   * @param acknowledgment acknowledgement handle for the consumed Kafka offset
   * @throws IllegalArgumentException if the record has an invalid Debezium identity or envelope
   * @throws IllegalStateException if the durable store reports an unmatched or conflicting event;
   *     the Kafka offset remains unacknowledged
   */
  @KafkaListener(
      topics = "${simplematch.kafka.topics.matching-commands:matching.commands}",
      groupId = "${simplematch.risk-service.cdc-delivery.consumer-group:risk-cdc-delivery}",
      containerFactory = "riskCdcDeliveryListenerContainerFactory",
      autoStartup = "${simplematch.risk-service.cdc-delivery.enabled:false}")
  public void onDelivery(
      ConsumerRecord<String, byte[]> record, Acknowledgment acknowledgment) {
    final CdcDeliveryObservation observation = toObservation(record);
    requireCorrelated(store.recordObservation(observation), observation.eventId());
    acknowledgment.acknowledge();
  }

  private CdcDeliveryObservation toObservation(ConsumerRecord<String, byte[]> record) {
    final UUID eventId = requireEventId(record);
    requireMessageKeyAndPayload(record);
    final String eventType = requiredHeader(record, EVENT_TYPE_HEADER);
    final String headersJson = requiredHeader(record, HEADERS_JSON_HEADER);
    if (record.timestamp() < 0) {
      throw new IllegalArgumentException("Debezium delivery must carry a publication timestamp");
    }
    return new CdcDeliveryObservation(
        new CdcDeliveryEnvelope(
            eventId,
            record.key(),
            new CdcDeliveryEnvelope.Payload(record.value(), eventType, headersJson),
            record.timestamp()),
        new DeliveryPosition(record.topic(), record.partition(), record.offset()),
        clock.millis());
  }

  private static UUID requireEventId(ConsumerRecord<String, byte[]> record) {
    final Header identity = record.headers().lastHeader(EVENT_ID_HEADER);
    if (identity == null || identity.value() == null) {
      throw new IllegalArgumentException("Debezium delivery must carry an id header");
    }
    return parseEventId(identity.value());
  }

  private static void requireMessageKeyAndPayload(ConsumerRecord<String, byte[]> record) {
    if (record.key() == null || record.key().isBlank()) {
      throw new IllegalArgumentException("Debezium delivery must carry a message key");
    }
    if (record.value() == null || record.value().length == 0) {
      throw new IllegalArgumentException("Debezium delivery must carry a non-empty payload");
    }
  }

  private static void requireCorrelated(CdcDeliveryObservationResult result, UUID eventId) {
    if (result == CdcDeliveryObservationResult.NOT_CORRELATED) {
      throw new IllegalStateException(
          "Risk has no CDC delivery observation for this Debezium event: " + eventId);
    }
    if (result == CdcDeliveryObservationResult.CONFLICT) {
      throw new IllegalStateException(
          "Risk found a conflicting CDC delivery observation for this Debezium event: "
              + eventId);
    }
  }

  private static UUID parseEventId(byte[] value) {
    try {
      return UUID.fromString(new String(value, StandardCharsets.UTF_8));
    } catch (IllegalArgumentException exception) {
      throw new IllegalArgumentException("Debezium delivery id header is not a UUID", exception);
    }
  }

  private static String requiredHeader(ConsumerRecord<String, byte[]> record, String name) {
    final Header header = record.headers().lastHeader(name);
    if (header == null || header.value() == null) {
      throw new IllegalArgumentException("Debezium delivery must carry a " + name + " header");
    }
    final String value = new String(header.value(), StandardCharsets.UTF_8);
    if (value.isBlank()) {
      throw new IllegalArgumentException("Debezium delivery " + name + " header must not be blank");
    }
    return value;
  }
}
