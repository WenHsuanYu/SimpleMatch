package com.simplematch.marketdataprojection.unified.kafka;

import com.google.protobuf.InvalidProtocolBufferException;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventTransportValidator;
import com.simplematch.marketdataprojection.runtime.MarketDataProjectionHandler;
import com.simplematch.marketdataprojection.runtime.MarketDataProjectionResult;
import com.simplematch.marketdataprojection.store.MarketDataSnapshotEncoder;
import com.simplematch.marketdataprojection.unified.source.VerifiedUnifiedSourceBoundary;
import com.simplematch.marketdatastreamer.stream.MarketDataSnapshotPublisher;
import com.simplematch.marketreference.MatchingTopologyProfile;
import java.util.Objects;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;

/**
 * Consumes every final Matching Event without acknowledging before durable PG projection commit.
 *
 * <p>After PG commits, the full gRPC snapshot is attempted before Kafka ACK to avoid losing
 * connected-subscriber notification when that ACK fails. Public fanout errors remain isolated;
 * invalid source records are never acknowledged or dead-lettered as successful projection work.
 */
public final class UnifiedMarketDataConsumer {
  private static final Logger LOGGER = LoggerFactory.getLogger(UnifiedMarketDataConsumer.class);
  private final MarketDataProjectionHandler projectionHandler;
  private final MarketDataSnapshotPublisher broadcaster;
  private final MatchingTopologyProfile topology;
  private final VerifiedUnifiedSourceBoundary initialSourceBoundary;
  private final MarketDataSnapshotEncoder snapshotEncoder = new MarketDataSnapshotEncoder();

  /** Creates the Local-only Kafka and durable projection seam. */
  public UnifiedMarketDataConsumer(
      MarketDataProjectionHandler projectionHandler,
      MarketDataSnapshotPublisher broadcaster,
      MatchingTopologyProfile topology,
      VerifiedUnifiedSourceBoundary initialSourceBoundary) {
    this.projectionHandler = Objects.requireNonNull(projectionHandler, "projectionHandler");
    this.broadcaster = Objects.requireNonNull(broadcaster, "broadcaster");
    this.topology = Objects.requireNonNull(topology, "topology");
    this.initialSourceBoundary =
        Objects.requireNonNull(initialSourceBoundary, "initialSourceBoundary");
  }

  /**
   * Validates identity, commits PostgreSQL, attempts full fanout, then ACKs the source offset.
   */
  @KafkaListener(
      id = "unified-market-data",
      containerFactory = "unifiedMarketDataKafkaListenerContainerFactory",
      topics = "${simplematch.market-data-projection.matching-events.topic:matching.events}",
      autoStartup = "${simplematch.market-data-projection.matching-events.enabled:false}",
      properties = "key.deserializer=org.apache.kafka.common.serialization.ByteArrayDeserializer")
  public void onMatchingEvent(
      ConsumerRecord<byte[], byte[]> record, Acknowledgment acknowledgment) {
    Objects.requireNonNull(record, "record");
    Objects.requireNonNull(acknowledgment, "acknowledgment");
    final FinalMatchingEventEnvelope envelope;
    try {
      envelope = FinalMatchingEventEnvelope.parse(record.value());
    } catch (InvalidProtocolBufferException invalid) {
      throw new IllegalArgumentException(
          "Kafka record contains an invalid final Matching Event protobuf", invalid);
    }
    FinalMatchingEventTransportValidator.requireKafkaRecord(
        record.key(), record.partition(), envelope, topology.partitionCount());
    initialSourceBoundary.requireEvent(envelope);

    final MarketDataProjectionResult result =
        projectionHandler.project(envelope, record.partition(), record.offset());
    // An attempted nonblocking fanout precedes the Kafka ACK: an ACK/coordinator failure must
    // not strand already committed latest PG state on a still-connected subscriber forever.
    // A failing public sink is isolated and cannot prevent the subsequent source ACK.
    result.snapshot().ifPresent(
        snapshot -> {
          try {
            broadcaster.publish(snapshotEncoder.snapshot(snapshot));
          } catch (RuntimeException failure) {
            // A failed public transport may omit an intermediate version. Fresh subscribers must
            // bootstrap the latest committed PG snapshot; critical source progress remains intact.
            if (LOGGER.isWarnEnabled()) {
              LOGGER.warn(
                  "Unified Market Data could not encode or publish the gRPC Snapshot "
                      + "after PostgreSQL commit. Kafka record: {}-{}@{}.",
                  record.topic(), record.partition(), record.offset(), failure);
            }
          }
        });
    // No failed, in-memory delayed retry, DLQ handoff or gRPC callback may acknowledge this source
    // unless the entire PostgreSQL projection transaction has already committed.
    acknowledgment.acknowledge();
  }
}
