package com.simplematch.marketdataprojection.unified.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import com.google.protobuf.ByteString;
import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.contracts.common.v2.Side;
import com.simplematch.contracts.common.v2.VenueInstrument;
import com.simplematch.contracts.matching.runtime.v1.ArtifactIdentity;
import com.simplematch.contracts.matching.runtime.v1.CommandHeader;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventTransportValidator;
import com.simplematch.contracts.matching.runtime.v1.MatchingCommand;
import com.simplematch.contracts.matching.runtime.v1.MatchingEvent;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventIdentityV1;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventType;
import com.simplematch.contracts.matching.runtime.v1.OpenBarrier;
import com.simplematch.contracts.matching.runtime.v1.OrderRested;
import com.simplematch.marketdataprojection.runtime.UnifiedMarketDataProjectionService;
import com.simplematch.marketdataprojection.store.JdbcUnifiedMarketDataProjectionStore;
import com.simplematch.marketdataprojection.unified.source.UnifiedRetainedEventHistoryVerifier;
import com.simplematch.marketdataprojection.unified.source.UnifiedSourceBoundaryVerifier;
import com.simplematch.marketdataprojection.unified.source.VerifiedUnifiedSourceBoundary;
import com.simplematch.marketdatastreamer.stream.MarketDataSnapshotPublisher;
import com.simplematch.marketreference.MatchingTopologyProfile;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.transaction.support.TransactionTemplate;

/** Proves the Local wire-level initial boundary despite a legacy String-deserializer factory. */
@EmbeddedKafka(partitions = 5, topics = {"matching.commands", "matching.events"})
class UnifiedRawKafkaBrokerTest {
  private static final String SESSION = "2026-08-17-regular";
  private static final String ARTIFACT_SHA = "a".repeat(64);
  private static final String ROUTING = "stable-least-loaded-v1";

  @Test
  @Timeout(90)
  void provesAllFiveRetainedBarriersAndExactBinaryMatchingEventKey(
      EmbeddedKafkaBroker broker) throws Exception {
    final String commandId = "0198a001-0000-7000-8000-000000000001";
    final byte[] eventId = MatchingEventIdentityV1.eventId(
        SESSION, 0, UUID.fromString(commandId), 0);
    try (var producer = new KafkaProducer<byte[], byte[]>(Map.of(
        ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString(),
        ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName(),
        ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName()))) {
      for (int partition = 0; partition < 5; partition++) {
        final MatchingCommand barrier = barrier(partition);
        producer.send(new ProducerRecord<>("matching.commands", partition,
            barrier.getHeader().getCommandId().getBytes(StandardCharsets.UTF_8),
            barrier.toByteArray())).get(10, TimeUnit.SECONDS);
      }
      producer.send(new ProducerRecord<>("matching.events", 0, eventId,
          event(commandId, eventId).toByteArray())).get(10, TimeUnit.SECONDS);
    }

    final var legacyFactory = new DefaultKafkaConsumerFactory<Object, Object>(Map.of(
        ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString(),
        ConsumerConfig.GROUP_ID_CONFIG, "unified-raw-broker-wire-test",
        ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName(),
        ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName()));
    final var raw = new UnifiedRawKafkaConsumers(legacyFactory);
    try (var commands = raw.factory().createConsumer("unified-test-proof-commands");
        var events = raw.factory().createConsumer("unified-test-proof-events")) {
      final var pinned = new UnifiedSourceBoundaryVerifier().verify(commands, events);
      assertThat(pinned.tradingSessionId()).isEqualTo(SESSION);
      assertThat(pinned.artifactIdentity().getContentSha256()).isEqualTo(ARTIFACT_SHA);

      final var partition = new TopicPartition("matching.events", 0);
      events.assign(List.of(partition));
      events.seek(partition, 0L);
      final var records = events.poll(Duration.ofSeconds(10));
      assertThat(records).hasSize(1);
      final var record = records.iterator().next();
      assertThat(record.key()).isInstanceOf(byte[].class);
      assertThat(record.value()).isInstanceOf(byte[].class);
      final byte[] wireKey = (byte[]) record.key();
      final byte[] wireValue = (byte[]) record.value();
      assertThat(wireKey).isEqualTo(eventId).hasSize(32);
      assertThat(wireValue).isEqualTo(event(commandId, eventId).toByteArray());
      final FinalMatchingEventEnvelope envelope = FinalMatchingEventEnvelope.parse(wireValue);
      FinalMatchingEventTransportValidator.requireKafkaRecord(
          wireKey, record.partition(), envelope, 5);
      pinned.requireEvent(envelope);
      assertThat(events.committed(Set.of(partition)).get(partition)).isNull();
      verifyKafkaCommitAfterRealPostgresTransaction(events, pinned, record, partition);
    }
  }

  private static void verifyKafkaCommitAfterRealPostgresTransaction(
      Consumer<Object, Object> brokerConsumer,
      VerifiedUnifiedSourceBoundary boundary,
      ConsumerRecord<Object, Object> record, TopicPartition partition) {
    final var dataSource = PostgresTestDatabase.create("market-data-projection");
    Flyway.configure().dataSource(dataSource)
        .schemas("market_data_projection")
        .defaultSchema("market_data_projection")
        .locations("classpath:db/migration/market-data-projection").load().migrate();
    final var jdbc = new JdbcTemplate(dataSource);
    final var store = new JdbcUnifiedMarketDataProjectionStore(jdbc);
    final var projector = new UnifiedMarketDataProjectionService(
        store, new TransactionTemplate(new DataSourceTransactionManager(dataSource)),
        Clock.fixed(Instant.parse("2026-08-17T01:02:03Z"), ZoneOffset.UTC));
    final var publisher = mock(MarketDataSnapshotPublisher.class);
    final var listener = new UnifiedMarketDataConsumer(
        projector, publisher, MatchingTopologyProfile.LOCAL_5_400, boundary);
    final var source = new ConsumerRecord<>(record.topic(), record.partition(), record.offset(),
        (byte[]) record.key(), (byte[]) record.value());

    assertThatThrownBy(() ->
            listener.onMatchingEvent(
                source,
                () -> {
                  throw new IllegalStateException("Kafka ACK coordinator unavailable");
                }))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Kafka ACK coordinator unavailable");
    // Unlike a synthetic callback-only test, the source is a record read from an actual broker
    // and the complete Book, inbox, generation, SHA prefix and progress are committed in PG.
    assertThat(store.nextSourceOffset(0)).isEqualTo(1L);
    assertThat(jdbc.queryForObject(
        "SELECT COUNT(*) FROM market_data_projection.unified_source_inbox", Long.class))
        .isEqualTo(1L);
    assertThat(store.latestSnapshots()).hasSize(1);
    assertThat(brokerConsumer.committed(Set.of(partition)).get(partition)).isNull();
    verify(publisher, times(1)).publish(any());

    final var acknowledgments = new AtomicInteger();
    listener.onMatchingEvent(source, acknowledgments::incrementAndGet);
    assertThat(acknowledgments.get()).isEqualTo(1);
    assertThat(store.nextSourceOffset(0)).isEqualTo(1L);
    assertThat(jdbc.queryForObject(
        "SELECT COUNT(*) FROM market_data_projection.unified_source_inbox", Long.class))
        .isEqualTo(1L);
    verify(publisher, times(1)).publish(any());
    brokerConsumer.commitSync(Map.of(partition, new OffsetAndMetadata(1L)));
    assertThat(brokerConsumer.committed(Set.of(partition)).get(partition).offset())
        .isEqualTo(1L);

    final var retained = new UnifiedRetainedEventHistoryVerifier();
    retained.verify(brokerConsumer, boundary, store::sourceCheckpoint);
    jdbc.update("UPDATE market_data_projection.unified_source_inbox "
        + "SET source_input_offset = source_input_offset + 1 "
        + "WHERE partition_id = 0 AND offset_value = 0");
    assertThatThrownBy(() -> retained.verify(brokerConsumer, boundary, store::sourceCheckpoint))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("provenance");
    jdbc.update("UPDATE market_data_projection.unified_source_inbox "
        + "SET source_input_offset = source_input_offset - 1 "
        + "WHERE partition_id = 0 AND offset_value = 0");
    jdbc.update("DELETE FROM market_data_projection.unified_source_inbox "
        + "WHERE partition_id = 0 AND offset_value = 0");
    assertThatThrownBy(() -> retained.verify(brokerConsumer, boundary, store::sourceCheckpoint))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Inbox");
  }

  private static MatchingCommand barrier(int partition) {
    final String id = UUID.nameUUIDFromBytes(
        ("barrier-" + partition).getBytes(StandardCharsets.UTF_8)).toString();
    return MatchingCommand.newBuilder()
        .setHeader(CommandHeader.newBuilder()
            .setSchemaVersion(1).setCommandId(id).setTradingSessionId(SESSION)
            .setPartitionId(partition)
            .setArtifactIdentity(ArtifactIdentity.newBuilder()
                .setTradingDay("2026-08-17").setContentSha256(ARTIFACT_SHA))
            .setRoutingAlgorithmVersion(ROUTING))
        .setOpenBarrier(OpenBarrier.newBuilder()
            .setExpectedPartitionCount(5).setEventSchemaVersion(1)
            .setEventIdentityVersion(1).setMatchingImageDigest("sha256:" + "b".repeat(64)))
        .build();
  }

  private static MatchingEvent event(String commandId, byte[] eventId) {
    return MatchingEvent.newBuilder()
        .setSchemaVersion(1).setIdentityVersion(1)
        .setEventId(ByteString.copyFrom(eventId))
        .setTradingSessionId(SESSION).setPartitionId(0)
        .setSourceCommandId(commandId).setSourceInputOffset(1).setOutputIndex(0)
        .setArtifactIdentity(ArtifactIdentity.newBuilder()
            .setTradingDay("2026-08-17").setContentSha256(ARTIFACT_SHA))
        .setRoutingAlgorithmVersion(ROUTING)
        .setEventType(MatchingEventType.MATCHING_EVENT_TYPE_ORDER_RESTED)
        .setOrderRested(OrderRested.newBuilder()
            .setOrderId("0198a001-0000-7000-8000-000000000011")
            .setAccountId("0198a001-0000-7000-8000-0000000000aa")
            .setInstrument(VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2330"))
            .setSide(Side.SIDE_BUY).setLeavesQuantityShares(100)
            .setRestingPriceUnits(100_000))
        .build();
  }
}
