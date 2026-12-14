package com.simplematch.accountservice.matching;

import com.google.protobuf.InvalidProtocolBufferException;
import com.simplematch.config.delivery.CriticalDeliveryController;
import com.simplematch.config.delivery.DeliveryDecision;
import com.simplematch.config.delivery.DeliveryPosition;
import com.simplematch.config.delivery.DeliveryRecord;
import com.simplematch.config.delivery.KafkaMatchingReadCursor;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventTransportValidator;
import com.simplematch.marketreference.MatchingTopologyProfile;
import java.util.List;
import java.util.Objects;
import java.util.OptionalLong;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;

/** Delivers final Matching Events to Account Authority without skipping failed offsets. */
public final class FinalMatchingEventAccountConsumer {
  /** Stable listener identity for verified transport readiness. */
  public static final String MATCHING_LISTENER_ID = "account-final-matching-events-listener";
  private static final String CONSUMER_GROUP =
      "${simplematch.account-service.final-matching-events."
          + "consumer-group:account-final-matching-events}";
  private static final Logger LOGGER =
      LoggerFactory.getLogger(FinalMatchingEventAccountConsumer.class);

  private final FinalMatchingEventAccountHandler accountHandler;
  private final CriticalDeliveryController deliveryController;
  private final AccountFinalMatchingEventStatus status;
  private final MatchingTopologyProfile topologyProfile;
  private final KafkaMatchingReadCursor verifiedCursor;

  /** Creates the live listener with authority to follow a pinned Kafka read cursor. */
  public FinalMatchingEventAccountConsumer(
      FinalMatchingEventAccountHandler accountHandler,
      CriticalDeliveryController deliveryController,
      AccountFinalMatchingEventStatus status,
      MatchingTopologyProfile topologyProfile,
      KafkaMatchingReadCursor verifiedCursor) {
    this.accountHandler = Objects.requireNonNull(accountHandler, "accountHandler");
    this.deliveryController =
        Objects.requireNonNull(deliveryController, "deliveryController");
    this.status = Objects.requireNonNull(status, "status");
    this.topologyProfile = Objects.requireNonNull(topologyProfile, "topologyProfile");
    this.verifiedCursor = Objects.requireNonNull(verifiedCursor, "verified Kafka cursor");
  }

  /** Commits one Kafka record after Account's final inbox and authority transaction commits. */
  @KafkaListener(
      id = MATCHING_LISTENER_ID,
      idIsGroup = false,
      containerFactory = "accountMatchingKafkaListenerContainerFactory",
      topics =
          "${simplematch.account-service.final-matching-events.topic:matching.events}",
      groupId = CONSUMER_GROUP,
      autoStartup =
          "${simplematch.account-service.final-matching-events.enabled:false}",
      properties =
          "key.deserializer=org.apache.kafka.common.serialization.ByteArrayDeserializer")
  public void onMatchingEvent(
      ConsumerRecord<byte[], byte[]> record,
      Acknowledgment acknowledgment,
      Consumer<?, ?> consumer) {
    try {
      deliver(record, acknowledgment, consumer,
          Objects.requireNonNull(verifiedCursor.positionFor(consumer, record)));
    } catch (RuntimeException | Error failure) {
      verifiedCursor.invalidate(consumer);
      throw failure;
    }
  }

  /** Direct delivery seam; the application transaction enforces dense, unpinned progress. */
  public void onRawMatchingEvent(
      ConsumerRecord<byte[], byte[]> record,
      Acknowledgment acknowledgment,
      Consumer<?, ?> consumer) {
    deliver(record, acknowledgment, consumer, null);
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
      seek(consumer, topicPartition, pausedOffset.getAsLong());
      consumer.pause(List.of(topicPartition));
      return;
    }
    final OptionalLong blockingOffset =
        deliveryController.blockingOffset(
            new DeliveryPosition.TopicPartition(record.topic(), record.partition()));
    if (blockingOffset.isPresent() && blockingOffset.getAsLong() < record.offset()) {
      requireRetryBoundary(readPosition, blockingOffset.getAsLong());
      seek(consumer, topicPartition, blockingOffset.getAsLong());
      return;
    }

    status.recordPending(record.partition(), record.offset(), record.timestamp(),
        readPosition == null ? 0L : readPosition.priorNext());
    final byte[] payload = record.value() == null ? new byte[0] : record.value();
    DeliveryRecord delivery = opaqueDelivery(record, payload);
    final FinalMatchingEventAccountOutcome outcome;
    try {
      final FinalMatchingEventEnvelope envelope =
          FinalMatchingEventEnvelope.parse(payload);
      delivery = finalEventDelivery(record, payload, envelope);
      FinalMatchingEventTransportValidator.requireKafkaRecord(
          record.key(), record.partition(), envelope, topologyProfile.partitionCount());
      final FinalMatchingEventAccountCommand command =
          FinalMatchingEventAccountAdapter.adapt(envelope);
      outcome = readPosition == null
          ? accountHandler.apply(command, record.partition(), record.offset())
          : accountHandler.applyVerified(command, readPosition);
    } catch (RuntimeException | InvalidProtocolBufferException failure) {
      final DeliveryDecision decision =
          deliveryController.onFailure(delivery, failure);
      if (LOGGER.isWarnEnabled()) {
        LOGGER.warn(
            "Account final Matching Event consumption failed: "
                + "topic={} partition={} offset={} decision={}",
            record.topic(),
            record.partition(),
            record.offset(),
            decision,
            failure);
      }
      if (decision == DeliveryDecision.QUARANTINED) {
        status.recordQuarantined(delivery.position());
        consumer.pause(List.of(topicPartition));
        return;
      }
      final long retryOffset = blockedOffset(delivery, decision);
      requireRetryBoundary(readPosition, retryOffset);
      seek(consumer, topicPartition, retryOffset);
      return;
    }
    if (outcome == FinalMatchingEventAccountOutcome.DUPLICATE) {
      deliveryController.recordDuplicate(delivery);
    }
    if (deliveryController.onSuccess(delivery) != DeliveryDecision.COMMIT) {
      throw new IllegalStateException("Account delivery blocked after PostgreSQL commit");
    }
    // An uncertain Kafka ACK is a transport failure, not a poisoned Account event.
    // The listener stops and assignment recovers from the committed PG predecessor.
    acknowledgment.acknowledge();
    if (readPosition != null) {
      verifiedCursor.acknowledged(readPosition);
    }
    status.recordCommitted(record.partition(), record.offset());
  }

  private static void requireRetryBoundary(
      KafkaMatchingReadCursor.ReadPosition position, long retryOffset) {
    if (position != null
        && (retryOffset < position.priorNext() || retryOffset > position.offset())) {
      throw new IllegalStateException("Account retry would leave verified Kafka read boundary");
    }
  }

  /** Resumes exactly the operator-repaired partition offset. */
  public void resume(DeliveryPosition position, long recoveredAtUnixMs) {
    deliveryController.resume(position, recoveredAtUnixMs);
    status.recordRecovered(position);
  }

  private DeliveryRecord opaqueDelivery(
      ConsumerRecord<byte[], byte[]> record, byte[] payload) {
    return new DeliveryRecord(
        record.topic() + ":" + record.partition() + ":" + record.offset(),
        new DeliveryPosition(
            record.topic(), record.partition(), record.offset()),
        payload);
  }

  private DeliveryRecord finalEventDelivery(
      ConsumerRecord<byte[], byte[]> record,
      byte[] payload,
      FinalMatchingEventEnvelope envelope) {
    return new DeliveryRecord(
        envelope.eventIdHex(),
        new DeliveryPosition(
            record.topic(), record.partition(), record.offset()),
        payload);
  }

  private long blockedOffset(
      DeliveryRecord delivery, DeliveryDecision decision) {
    if (decision == DeliveryDecision.BLOCKED) {
      return deliveryController
          .blockingOffset(delivery.position().topicPartition())
          .orElse(delivery.position().offset());
    }
    return delivery.position().offset();
  }

  private void seek(
      Consumer<?, ?> consumer, TopicPartition partition, long offset) {
    consumer.seek(partition, offset);
  }
}
