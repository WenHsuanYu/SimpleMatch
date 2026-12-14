package com.simplematch.queryservice.kafka;

import com.google.protobuf.InvalidProtocolBufferException;
import com.simplematch.config.delivery.KafkaMatchingReadCursor;
import com.simplematch.contracts.account.v2.AccountLifecycleEvent;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventTransportValidator;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.queryservice.runtime.QueryProjectionApplicationService;
import com.simplematch.queryservice.store.QueryProjectionGapException;
import com.simplematch.queryservice.store.QueryProjectionSource;
import com.simplematch.queryservice.store.QueryProjectionStore;
import java.time.Clock;
import java.util.Objects;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;

/** Runs independent asynchronous consumers for final Matching and Account lifecycle facts. */
public final class QueryProjectionKafkaConsumer {
  /** Listener identity used to stop the Matching projection before a rebuild. */
  public static final String MATCHING_LISTENER_ID = "query-service-matching-events";

  /** Listener identity used to stop the Account projection before a rebuild. */
  public static final String ACCOUNT_LISTENER_ID = "query-service-account-lifecycle";

  private static final Logger LOGGER =
      LoggerFactory.getLogger(QueryProjectionKafkaConsumer.class);
  private final QueryProjectionApplicationService projectionService;
  private final QueryProjectionStore store;
  private final Clock clock;
  private final MatchingTopologyProfile topologyProfile;
  private final KafkaMatchingReadCursor verifiedCursor;

  /** Creates the query-only consumer seam; no critical service is called from this class. */
  public QueryProjectionKafkaConsumer(
      QueryProjectionApplicationService projectionService,
      QueryProjectionStore store,
      Clock clock,
      MatchingTopologyProfile topologyProfile,
      KafkaMatchingReadCursor verifiedCursor) {
    this.projectionService =
        Objects.requireNonNull(projectionService, "projectionService");
    this.store = Objects.requireNonNull(store, "store");
    this.clock = Objects.requireNonNull(clock, "clock");
    this.topologyProfile = Objects.requireNonNull(topologyProfile, "topologyProfile");
    this.verifiedCursor = Objects.requireNonNull(verifiedCursor, "verified Kafka cursor");
  }

  /** Applies a final Matching Event only after the local PostgreSQL transaction succeeds. */
  @KafkaListener(
      id = MATCHING_LISTENER_ID,
      containerFactory = "queryMatchingKafkaListenerContainerFactory",
      topics =
          "${simplematch.query-service.matching-events.topic:matching.events}",
      groupId =
          "${simplematch.query-service.matching-events.consumer-group:"
              + "query-service-matching-events}",
      autoStartup =
          "${simplematch.query-service.matching-events.enabled:false}",
      properties =
          "key.deserializer=org.apache.kafka.common.serialization.ByteArrayDeserializer")
  public void onMatchingEvent(
      ConsumerRecord<byte[], byte[]> record, Acknowledgment acknowledgment,
      Consumer<?, ?> consumer) {
    final var readPosition =
        Objects.requireNonNull(verifiedCursor.positionFor(consumer, record));
    final QueryProjectionSource source = source(record);
    final byte[] rawPayload =
        record.value() == null ? new byte[0] : record.value();
    try {
      final FinalMatchingEventEnvelope envelope =
          FinalMatchingEventEnvelope.parse(rawPayload);
      FinalMatchingEventTransportValidator.requireKafkaRecord(
          record.key(), record.partition(), envelope, topologyProfile.partitionCount());
      projectionService.projectVerifiedMatching(envelope, source, readPosition);
    } catch (QueryProjectionGapException gap) {
      store.markVerifiedRecoveryRequired(source, readPosition);
      if (LOGGER.isWarnEnabled()) {
        LOGGER.warn(
            "Query Matching projection requires replay. Kafka partition={} offset={}",
            record.partition(),
            record.offset(),
            gap);
      }
      throw new IllegalStateException("Query Matching projection requires replay", gap);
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
      topics =
          "${simplematch.query-service.account-lifecycle.topic:account.lifecycle}",
      groupId =
          "${simplematch.query-service.account-lifecycle.consumer-group:"
              + "query-service-account-lifecycle}",
      autoStartup =
          "${simplematch.query-service.account-lifecycle.enabled:false}")
  public void onAccountLifecycle(
      ConsumerRecord<String, byte[]> record, Acknowledgment acknowledgment) {
    final byte[] rawPayload =
        record.value() == null ? new byte[0] : record.value();
    try {
      projectionService.projectAccountLifecycle(
          AccountLifecycleEvent.parseFrom(rawPayload),
          rawPayload,
          source(record));
      acknowledgment.acknowledge();
    } catch (QueryProjectionGapException gap) {
      store.markRecoveryRequired(source(record));
      if (LOGGER.isWarnEnabled()) {
        LOGGER.warn(
            "Query Account projection requires replay. Kafka partition={} offset={}. "
                + "The listener recorded the gap.",
            record.partition(),
            record.offset(),
            gap);
      }
      acknowledgment.acknowledge();
    } catch (RuntimeException | InvalidProtocolBufferException failure) {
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
  }

  private QueryProjectionSource source(ConsumerRecord<?, ?> record) {
    return new QueryProjectionSource(
        record.topic(), record.partition(), record.offset(), clock.millis());
  }
}
