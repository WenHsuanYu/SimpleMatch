package com.simplematch.tradeledger.kafka;

import com.google.protobuf.InvalidProtocolBufferException;
import com.simplematch.config.delivery.CriticalDeliveryController;
import com.simplematch.config.delivery.DeliveryDecision;
import com.simplematch.config.delivery.DeliveryPosition;
import com.simplematch.config.delivery.DeliveryRecord;
import com.simplematch.config.delivery.KafkaMatchingReadCursor;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventTransportValidator;
import com.simplematch.tradeledger.matching.MatchingEventPersistenceHandler;
import com.simplematch.tradeledger.matching.MatchingEventPersistenceOutcome;
import java.util.List;
import java.util.OptionalLong;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;

/** Commits final-event Kafka offsets only after Trade Ledger's local transaction has committed. */
public final class KafkaMatchingEventConsumer {
  /** Stable listener identity for verified transport readiness. */
  public static final String MATCHING_LISTENER_ID = "trade-ledger-matching-events-listener";
  private static final Logger LOGGER =
      LoggerFactory.getLogger(KafkaMatchingEventConsumer.class);

  private final MatchingEventPersistenceHandler tradeLedgerHandler;
  private final CriticalDeliveryController deliveryController;
  private final MatchingEventStatus status;
  private final KafkaMatchingReadCursor readCursor;

  /** Creates the runtime consumer with a durable, verified source read cursor. */
  public KafkaMatchingEventConsumer(
      MatchingEventPersistenceHandler tradeLedgerHandler,
      CriticalDeliveryController deliveryController,
      MatchingEventStatus status,
      KafkaMatchingReadCursor readCursor) {
    this.tradeLedgerHandler = tradeLedgerHandler;
    this.deliveryController = deliveryController;
    this.status = status;
    this.readCursor = readCursor;
  }

  /** Consumes one final Matching Event and never skips a failed or quarantined offset. */
  @KafkaListener(
      id = MATCHING_LISTENER_ID,
      idIsGroup = false,
      containerFactory = "tradeLedgerMatchingKafkaListenerContainerFactory",
      topics = "${simplematch.trade-ledger.matching-events.topic:matching.events}",
      autoStartup = "${simplematch.trade-ledger.matching-events.enabled:false}",
      properties =
          "key.deserializer=org.apache.kafka.common.serialization.ByteArrayDeserializer")
  public void onMatchingEvent(
      ConsumerRecord<byte[], byte[]> record,
      Acknowledgment acknowledgment,
      Consumer<?, ?> consumer) {
    try {
      deliver(record, acknowledgment, consumer, readCursor.positionFor(consumer, record));
    } catch (RuntimeException | Error failure) {
      readCursor.invalidate(consumer);
      throw failure;
    }
  }

  private void deliver(
      ConsumerRecord<byte[], byte[]> record,
      Acknowledgment acknowledgment,
      Consumer<?, ?> consumer,
      KafkaMatchingReadCursor.ReadPosition readPosition) {
    final TopicPartition topicPartition =
        new TopicPartition(record.topic(), record.partition());
    final OptionalLong pausedOffset =
        deliveryController.pausedOffset(
            new DeliveryPosition.TopicPartition(record.topic(), record.partition()));
    if (pausedOffset.isPresent() && pausedOffset.getAsLong() <= record.offset()) {
      requireRetryBoundary(readPosition, pausedOffset.getAsLong());
      consumer.seek(topicPartition, pausedOffset.getAsLong());
      consumer.pause(List.of(topicPartition));
      return;
    }
    final OptionalLong blockingOffset =
        deliveryController.blockingOffset(
            new DeliveryPosition.TopicPartition(record.topic(), record.partition()));
    if (blockingOffset.isPresent() && blockingOffset.getAsLong() < record.offset()) {
      requireRetryBoundary(readPosition, blockingOffset.getAsLong());
      consumer.seek(topicPartition, blockingOffset.getAsLong());
      return;
    }

    status.recordPending(record.partition(), record.offset(), record.timestamp(),
        readPosition.expectedNextOffset());
    final byte[] payload = record.value() == null ? new byte[0] : record.value();
    DeliveryRecord delivery = opaqueDelivery(record, payload);
    final MatchingEventPersistenceOutcome outcome;
    try {
      final FinalMatchingEventEnvelope envelope =
          FinalMatchingEventEnvelope.parse(payload);
      delivery = finalEventDelivery(record, payload, envelope);
      FinalMatchingEventTransportValidator.requireKafkaRecord(
          record.key(), record.partition(), envelope, readCursor.partitionCount());
      outcome = tradeLedgerHandler.persistVerified(envelope, readPosition);
    } catch (RuntimeException | InvalidProtocolBufferException failure) {
      final DeliveryDecision decision =
          deliveryController.onFailure(delivery, failure);
      if (LOGGER.isWarnEnabled()) {
        LOGGER.warn(
            "Trade Ledger Matching Event delivery failed. "
                + "Kafka topic={} partition={} offset={} decision={}",
            record.topic(),
            record.partition(),
            record.offset(),
            decision,
            failure);
      }
      final long retryOffset = blockedOffset(delivery, decision);
      requireRetryBoundary(readPosition, retryOffset);
      consumer.seek(topicPartition, retryOffset);
      if (decision == DeliveryDecision.QUARANTINED) {
        status.recordQuarantined(delivery.position());
        consumer.pause(List.of(topicPartition));
      }
      return;
    }
    if (outcome == MatchingEventPersistenceOutcome.DUPLICATE) {
      deliveryController.recordDuplicate(delivery);
    }
    if (deliveryController.onSuccess(delivery) != DeliveryDecision.COMMIT) {
      throw new IllegalStateException("Trade Ledger delivery blocked after PostgreSQL commit");
    }
    // Never quarantine an uncertain ACK after PostgreSQL has already committed.
    acknowledgment.acknowledge();
    readCursor.acknowledged(readPosition);
    status.recordCommitted(record.partition(), record.offset());
  }

  private static void requireRetryBoundary(
      KafkaMatchingReadCursor.ReadPosition position, long retryOffset) {
    if (retryOffset < position.expectedNextOffset() || retryOffset > position.offset()) {
      throw new IllegalStateException(
          "Trade Ledger retry would leave verified Kafka read boundary");
    }
  }

  private DeliveryRecord opaqueDelivery(
      ConsumerRecord<byte[], byte[]> record, byte[] payload) {
    return new DeliveryRecord(
        record.topic() + ":" + record.partition() + ":" + record.offset(),
        new DeliveryPosition(record.topic(), record.partition(), record.offset()),
        payload);
  }

  private DeliveryRecord finalEventDelivery(
      ConsumerRecord<byte[], byte[]> record,
      byte[] payload,
      FinalMatchingEventEnvelope envelope) {
    return new DeliveryRecord(
        envelope.eventIdHex(),
        new DeliveryPosition(record.topic(), record.partition(), record.offset()),
        payload);
  }

  private long blockedOffset(DeliveryRecord delivery, DeliveryDecision decision) {
    if (decision == DeliveryDecision.BLOCKED) {
      return deliveryController
          .blockingOffset(delivery.position().topicPartition())
          .orElse(delivery.position().offset());
    }
    return delivery.position().offset();
  }

}
