package com.simplematch.marketdatastreamer.stream;

import com.google.protobuf.InvalidProtocolBufferException;
import com.simplematch.contracts.marketdata.runtime.v1.MarketDataSnapshot;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;

/** Durably accepts complete snapshots before publication and Kafka acknowledgment. */
public final class MarketDataSnapshotKafkaConsumer {
  private static final Logger LOGGER =
      LoggerFactory.getLogger(MarketDataSnapshotKafkaConsumer.class);
  private final MarketDataSnapshotPublisher broadcaster;
  private final MarketDataSnapshotAcceptanceService acceptance;

  /** Creates the consumer over the durable acceptance and public fan-out boundaries. */
  public MarketDataSnapshotKafkaConsumer(
      MarketDataSnapshotPublisher broadcaster, MarketDataSnapshotAcceptanceService acceptance) {
    this.broadcaster = broadcaster;
    this.acceptance = acceptance;
  }

  /**
   * Accepts one complete snapshot. Invalid or non-snapshot values are isolated to this consumer;
   * they cannot interrupt Matching or the critical downstream consumers.
   */
  @KafkaListener(
      containerFactory = "marketDataSnapshotKafkaListenerContainerFactory",
      topics = "${simplematch.marketdata-streamer.topic:marketdata.events}",
      groupId = "${simplematch.marketdata-streamer.consumer-group:marketdata-streamer}",
      autoStartup = "${simplematch.marketdata-streamer.enabled:false}")
  public void accept(ConsumerRecord<String, byte[]> record, Acknowledgment acknowledgment) {
    final byte[] payload = record.value() == null ? new byte[0] : record.value();
    final MarketDataSnapshot snapshot;
    try {
      snapshot = MarketDataSnapshot.parseFrom(payload);
    } catch (InvalidProtocolBufferException invalid) {
      logInvalid(record);
      acknowledgment.acknowledge();
      return;
    }
    if (!MarketDataSnapshotValidation.isValid(record.key(), snapshot)) {
      logInvalid(record);
      acknowledgment.acknowledge();
      return;
    }

    final var outcome = acceptance.accept(snapshot, payload);
    if (outcome == MarketDataSnapshotAcceptanceService.Outcome.ACCEPTED) {
      broadcaster.publish(snapshot);
    } else if (outcome == MarketDataSnapshotAcceptanceService.Outcome.CONFLICT) {
      if (LOGGER.isWarnEnabled()) {
        LOGGER.warn(
            "discarding conflicting market-data snapshot at {}:{}:{}",
            record.topic(), record.partition(), record.offset());
      }
    }
    acknowledgment.acknowledge();
  }

  private static void logInvalid(ConsumerRecord<String, byte[]> record) {
    if (LOGGER.isWarnEnabled()) {
      LOGGER.warn(
          "discarding invalid market-data snapshot at {}:{}:{}",
          record.topic(), record.partition(), record.offset());
    }
  }
}
