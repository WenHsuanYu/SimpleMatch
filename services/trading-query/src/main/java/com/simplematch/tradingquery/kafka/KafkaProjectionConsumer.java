package com.simplematch.tradingquery.kafka;

import com.google.protobuf.InvalidProtocolBufferException;
import com.simplematch.config.delivery.KafkaMatchingReadCursor;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventTransportValidator;
import com.simplematch.tradingquery.runtime.ProjectionApplicationService;
import com.simplematch.tradingquery.store.ProjectionGapException;
import com.simplematch.tradingquery.store.ProjectionSource;
import com.simplematch.tradingquery.store.ProjectionStore;
import com.simplematch.tradingquery.store.ValidatedAccountLifecycleEvent;
import java.time.Clock;
import java.time.DateTimeException;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;

/** Runs independent asynchronous consumers for final Matching and Account lifecycle facts. */
public final class KafkaProjectionConsumer {
  /** Matching projection listener identity. */
  public static final String MATCHING_LISTENER_ID = "query-service-matching-events";

  /** Account projection listener identity. */
  public static final String ACCOUNT_LISTENER_ID = "query-service-account-lifecycle";

  private static final Logger LOGGER =
      LoggerFactory.getLogger(KafkaProjectionConsumer.class);
  private final ProjectionApplicationService projectionService;
  private final ProjectionStore store;
  private final Clock clock;
  private final KafkaMatchingReadCursor verifiedCursor;

  /** Creates the query-only consumer seam; no critical service is called from this class. */
  public KafkaProjectionConsumer(
      ProjectionApplicationService projectionService,
      ProjectionStore store,
      Clock clock,
      KafkaMatchingReadCursor verifiedCursor) {
    this.projectionService = projectionService;
    this.store = store;
    this.clock = clock;
    this.verifiedCursor = verifiedCursor;
  }

  /** Applies a final Matching Event only after the local PostgreSQL transaction succeeds. */
  @KafkaListener(
      id = MATCHING_LISTENER_ID,
      containerFactory = "queryMatchingKafkaListenerContainerFactory",
      topics =
          "${simplematch.trading-query.matching-events.topic:matching.events}",
      groupId =
          "${simplematch.trading-query.matching-events.consumer-group:"
              + "query-service-matching-events}",
      autoStartup =
          "${simplematch.trading-query.matching-events.enabled:false}",
      properties =
          "key.deserializer=org.apache.kafka.common.serialization.ByteArrayDeserializer")
  public void onMatchingEvent(
      ConsumerRecord<byte[], byte[]> record, Acknowledgment acknowledgment,
      Consumer<?, ?> consumer) {
    final var readPosition = verifiedCursor.positionFor(consumer, record);
    final ProjectionSource source = source(record);
    final byte[] rawPayload =
        record.value() == null ? new byte[0] : record.value();
    try {
      final FinalMatchingEventEnvelope envelope =
          FinalMatchingEventEnvelope.parse(rawPayload);
      FinalMatchingEventTransportValidator.requireKafkaRecord(
          record.key(), record.partition(), envelope, verifiedCursor.partitionCount());
      projectionService.projectVerifiedMatching(envelope, source, readPosition);
    } catch (RuntimeException | InvalidProtocolBufferException failure) {
      if (LOGGER.isWarnEnabled()) {
        LOGGER.warn(
            "Query Matching projection failed at Kafka partition={} offset={}. "
                + "Check the offset commit status.",
            record.partition(),
            record.offset(),
            failure);
      }
      throw new IllegalStateException(
          "Query Matching projection failed", failure);
    }
    // An uncertain synchronous ACK stops the listener; it is not a projection gap.
    acknowledgment.acknowledge();
    verifiedCursor.acknowledged(readPosition);
  }

  /** Applies an Account lifecycle fact only after the local PostgreSQL transaction succeeds. */
  @KafkaListener(
      id = ACCOUNT_LISTENER_ID,
      containerFactory = "queryAccountKafkaListenerContainerFactory",
      topics =
          "${simplematch.trading-query.account-lifecycle.topic:account.lifecycle}",
      groupId =
          "${simplematch.trading-query.account-lifecycle.consumer-group:"
              + "query-service-account-lifecycle}",
      autoStartup =
          "${simplematch.trading-query.account-lifecycle.enabled:false}")
  public void onAccountLifecycle(
      ConsumerRecord<String, byte[]> record, Acknowledgment acknowledgment) {
    final byte[] rawPayload =
        record.value() == null ? new byte[0] : record.value();
    final ProjectionSource source = source(record);
    boolean capacity = false;
    try {
      final var validated = ValidatedAccountLifecycleEvent.parse(rawPayload);
      capacity = validated.isCapacity();
      if (capacity && !validated.matchesAccountId(record.key())) {
        throw new IllegalArgumentException("Account capacity key differs from AccountID");
      }
      projectionService.projectAccountLifecycle(validated, source);
    } catch (ProjectionGapException gap) {
      if (capacity) {
        markCapacityRecovery(source, gap);
        throw gap;
      }
      store.markAccountRecoveryRequired(source);
      if (LOGGER.isWarnEnabled()) {
        LOGGER.warn(
            "Query Account projection requires replay. Kafka partition={} offset={}. "
                + "The listener recorded the gap.",
            record.partition(),
            record.offset(),
            gap);
      }
    } catch (RuntimeException | InvalidProtocolBufferException failure) {
      if ((capacity && (failure instanceof IllegalArgumentException
          || failure instanceof IllegalStateException
          || failure instanceof DateTimeException
          || failure instanceof DataIntegrityViolationException))
          || ValidatedAccountLifecycleEvent.isCapacityParseFailure(failure)) {
        markCapacityRecovery(source, failure);
      }
      if (LOGGER.isWarnEnabled()) {
        LOGGER.warn(
            "Query Account projection failed at Kafka partition={} offset={}. "
                + "Check the offset commit status.",
            record.partition(),
            record.offset(),
            failure);
      }
      throw new IllegalStateException(
          "Query Account projection failed", failure);
    }
    acknowledgment.acknowledge();
  }

  private void markCapacityRecovery(ProjectionSource source, Throwable failure) {
    try {
      store.markAccountRecoveryRequired(source);
    } catch (RuntimeException markerFailure) {
      failure.addSuppressed(markerFailure);
    }
  }

  private ProjectionSource source(ConsumerRecord<?, ?> record) {
    return new ProjectionSource(
        record.topic(), record.partition(), record.offset(), clock.millis());
  }
}
