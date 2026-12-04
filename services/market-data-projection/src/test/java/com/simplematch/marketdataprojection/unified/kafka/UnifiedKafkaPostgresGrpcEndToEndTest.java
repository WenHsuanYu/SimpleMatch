package com.simplematch.marketdataprojection.unified.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.simplematch.config.GrpcProperties;
import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.contracts.common.v2.Side;
import com.simplematch.contracts.common.v2.VenueInstrument;
import com.simplematch.contracts.marketdata.runtime.v1.MarketDataServiceGrpc;
import com.simplematch.contracts.marketdata.runtime.v1.MarketDataSnapshot;
import com.simplematch.contracts.marketdata.runtime.v1.PriceLevel;
import com.simplematch.contracts.marketdata.runtime.v1.SubscribeMarketDataRequest;
import com.simplematch.contracts.matching.runtime.v1.ArtifactIdentity;
import com.simplematch.contracts.matching.runtime.v1.CancellationReason;
import com.simplematch.contracts.matching.runtime.v1.CommandHeader;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventTransportValidator;
import com.simplematch.contracts.matching.runtime.v1.MatchingCommand;
import com.simplematch.contracts.matching.runtime.v1.MatchingEvent;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventIdentityV1;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventType;
import com.simplematch.contracts.matching.runtime.v1.OpenBarrier;
import com.simplematch.contracts.matching.runtime.v1.OrderRested;
import com.simplematch.contracts.matching.runtime.v1.OrderTerminal;
import com.simplematch.marketdataprojection.runtime.UnifiedMarketDataProjectionService;
import com.simplematch.marketdataprojection.store.JdbcUnifiedMarketDataProjectionStore;
import com.simplematch.marketdataprojection.unified.grpc.UnifiedMarketDataGrpcConfiguration;
import com.simplematch.marketdataprojection.unified.grpc.UnifiedMarketDataGrpcServer;
import com.simplematch.marketdataprojection.unified.source.UnifiedSourceBoundaryVerifier;
import com.simplematch.marketdatastreamer.stream.MarketDataSnapshotPublisher;
import com.simplematch.marketreference.MatchingTopologyProfile;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;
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
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Physical Kafka bytes and real PostgreSQL V6 commits feed the production public TCP gRPC stream.
 *
 * <p>The test invokes the production listener directly on records read from an Embedded Kafka
 * broker. It performs real broker offset commits but does not certify Spring listener-container
 * scheduling, consumer-group rebalances, separate application processes or deployed resources.
 */
@EmbeddedKafka(partitions = 5, topics = {"matching.commands", "matching.events"})
class UnifiedKafkaPostgresGrpcEndToEndTest {
  private static final String SESSION = "2026-08-17-regular";
  private static final String ROUTING = "stable-least-loaded-v1";
  private static final String ARTIFACT_SHA = "a".repeat(64);
  private static final String ACCOUNT = "0198a001-0000-7000-8000-0000000000aa";
  private static final int LEVELS = 5;
  private static final int EVENT_COUNT = 2 * LEVELS + 1;
  private static final TopicPartition SOURCE = new TopicPartition("matching.events", 0);
  private static final Clock CLOCK = Clock.fixed(
      Instant.parse("2026-08-17T01:02:03Z"), ZoneOffset.UTC);

  @Test
  @Timeout(150)
  void brokerRestedEventsCommitFiveByFiveBookAndPublishRealTcpBootstrapAndLive(
      EmbeddedKafkaBroker broker) throws Exception {
    final List<MatchingEvent> published = IntStream.range(0, EVENT_COUNT)
        .mapToObj(UnifiedKafkaPostgresGrpcEndToEndTest::fixtureEvent).toList();
    publishPhysicalKafkaRecords(broker, published);

    final var applicationFactory = new DefaultKafkaConsumerFactory<Object, Object>(Map.of(
        ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString(),
        ConsumerConfig.GROUP_ID_CONFIG, "unified-tcp-physical-" + UUID.randomUUID(),
        ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName(),
        ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName()));
    final var raw = new UnifiedRawKafkaConsumers(applicationFactory);
    try (var commands = raw.factory().createConsumer("open-barriers");
        var boundaries = raw.factory().createConsumer("source-boundary");
        var events = raw.factory().createConsumer("physical-market-events")) {
      final var pinned = new UnifiedSourceBoundaryVerifier().verify(commands, boundaries);
      assertThat(pinned.tradingSessionId()).isEqualTo(SESSION);
      assertThat(pinned.artifactIdentity().getContentSha256()).isEqualTo(ARTIFACT_SHA);
      final List<ConsumerRecord<byte[], byte[]>> physical = readPhysicalEvents(events, published);

      final var dataSource = PostgresTestDatabase.create("market-data-projection");
      Flyway.configure().dataSource(dataSource).schemas("market_data_projection")
          .defaultSchema("market_data_projection")
          .locations("classpath:db/migration/market-data-projection").load().migrate();
      final var jdbc = new JdbcTemplate(dataSource);
      final var store = new JdbcUnifiedMarketDataProjectionStore(jdbc);
      final var projection = new UnifiedMarketDataProjectionService(
          store, new TransactionTemplate(new DataSourceTransactionManager(dataSource)), CLOCK);
      final var acknowledgments = new AtomicInteger();

      new ApplicationContextRunner()
          .withUserConfiguration(UnifiedMarketDataGrpcConfiguration.class)
          .withBean(JdbcUnifiedMarketDataProjectionStore.class, () -> store)
          .withBean(GrpcProperties.class, () -> new GrpcProperties(null))
          .withPropertyValues(
              "simplematch.market-data-projection.unified.enabled=true",
              "simplematch.market-data-projection.unified.grpc.port=0",
              "simplematch.market-data-projection.unified.grpc.subscriber-queue-capacity=16",
              "simplematch.market-data-projection.unified.grpc.maximum-subscribers=2")
          .run(context -> {
            assertThat(context).hasNotFailed();
            final var server = context.getBean(UnifiedMarketDataGrpcServer.class);
            assertThat(server.boundPort()).isPositive();
            final var listener =
                new UnifiedMarketDataConsumer(
                    projection,
                    context.getBean(MarketDataSnapshotPublisher.class),
                    MatchingTopologyProfile.LOCAL_5_400,
                    pinned);

            for (int offset = 0; offset < LEVELS; offset++) {
              deliverAndCommit(
                  listener, physical.get(offset), events, store, jdbc, acknowledgments);
            }
            assertDurable(jdbc, store, published.get(4), 5, 5, 0, 5);
            final var request =
                SubscribeMarketDataRequest.newBuilder().addSymbols("XTAI:2330").build();
            final ManagedChannel initial = openChannel(server);
            try {
              final var subscriber = new TcpSubscriber();
              MarketDataServiceGrpc.newStub(initial)
                  .subscribeMarketDataSnapshots(request, subscriber);
              assertSnapshot(subscriber.next(), published.get(4), 5, 5, 0, 4);
              for (int offset = LEVELS; offset < 2 * LEVELS; offset++) {
                deliverAndCommit(
                    listener, physical.get(offset), events, store, jdbc, acknowledgments);
                assertSnapshot(
                    subscriber.next(),
                    published.get(offset),
                    offset + 1,
                    LEVELS,
                    offset + 1 - LEVELS,
                    offset);
              }
              assertDurable(jdbc, store, published.get(9), 10, 5, 5, 10);

              // The IOC remainder is a real retained Kafka source record, but it changes no Book.
              deliverAndCommit(listener, physical.get(10), events, store, jdbc, acknowledgments);
              assertDurable(jdbc, store, published.get(9), 10, 5, 5, 11);
              assertThat(subscriber.noneWithin(Duration.ofMillis(500))).isTrue();
              assertThat(subscriber.failure.get()).isNull();
            } finally {
              initial.shutdownNow();
            }

            // A newly connected public TCP subscriber must bootstrap the latest durable view.
            final ManagedChannel reconnected = openChannel(server);
            try {
              final var subscriber = new TcpSubscriber();
              MarketDataServiceGrpc.newStub(reconnected)
                  .subscribeMarketDataSnapshots(request, subscriber);
              assertSnapshot(subscriber.next(), published.get(9), 10, 5, 5, 9);
              assertThat(subscriber.failure.get()).isNull();
            } finally {
              reconnected.shutdownNow();
            }
            assertThat(acknowledgments.get()).isEqualTo(EVENT_COUNT);
            assertThat(events.committed(Set.of(SOURCE)).get(SOURCE).offset())
                .isEqualTo(EVENT_COUNT);
          });
    }
  }

  private static void deliverAndCommit(
      UnifiedMarketDataConsumer listener, ConsumerRecord<byte[], byte[]> record,
      Consumer<Object, Object> broker, JdbcUnifiedMarketDataProjectionStore store,
      JdbcTemplate jdbc, AtomicInteger acknowledged) {
    listener.onMatchingEvent(record, () -> {
      // A real Kafka commit is made only after the PostgreSQL transaction is observable.
      final long committedNext = record.offset() + 1L;
      assertThat(store.nextSourceOffset(0)).isEqualTo(committedNext);
      assertThat(jdbc.queryForObject(
          "SELECT COUNT(*) FROM market_data_projection.unified_source_inbox", Long.class))
          .isEqualTo(committedNext);
      broker.commitSync(Map.of(SOURCE, new OffsetAndMetadata(committedNext)));
      acknowledged.incrementAndGet();
    });
  }

  private static void assertDurable(
      JdbcTemplate jdbc, JdbcUnifiedMarketDataProjectionStore store, MatchingEvent source,
      int expectedSequence, int bids, int asks, int expectedInbox) {
    final byte[] bytes = jdbc.queryForObject(
        "SELECT snapshot_payload FROM market_data_projection.unified_instrument_latest "
            + "WHERE venue_mic='XTAI' AND symbol='2330'", byte[].class);
    assertThat(bytes).isNotNull();
    final MarketDataSnapshot committed;
    try {
      committed = MarketDataSnapshot.parseFrom(bytes);
    } catch (InvalidProtocolBufferException invalid) {
      throw new AssertionError("PostgreSQL stored an invalid public protobuf", invalid);
    }
    assertSnapshot(committed, source, expectedSequence, bids, asks, expectedSequence - 1);
    assertThat(store.latestSnapshots()).containsExactly(committed);
    assertThat(store.nextSourceOffset(0)).isEqualTo(expectedInbox);
    assertThat(jdbc.queryForObject(
        "SELECT COUNT(*) FROM market_data_projection.unified_source_inbox", Long.class))
        .isEqualTo(expectedInbox);
    assertThat(jdbc.queryForObject(
        "SELECT COUNT(*) FROM market_data_projection.unified_order_book_entries", Long.class))
        .isEqualTo(bids + asks);
  }

  private static void assertSnapshot(MarketDataSnapshot actual, MatchingEvent source,
      int sequence, int bidLevels, int askLevels, long physicalOffset) {
    assertThat(actual).isNotNull();
    assertThat(actual.getSchemaVersion()).isEqualTo(1);
    assertThat(actual.getIsSnapshot()).isTrue();
    assertThat(actual.getTradingSessionId()).isEqualTo(SESSION);
    assertThat(actual.getVenueMic()).isEqualTo("XTAI");
    assertThat(actual.getSymbol()).isEqualTo("2330");
    assertThat(actual.getInstrumentSequence()).isEqualTo(sequence);
    assertThat(actual.getSourcePartitionId()).isZero();
    assertThat(actual.getSourceKafkaOffset()).isEqualTo(physicalOffset);
    assertThat(actual.getGeneratedAtUnixMs()).isEqualTo(CLOCK.millis());
    assertThat(actual.getHasLastTrade()).isFalse();
    assertThat(actual.getSourceMatchingEventId()).isEqualTo(
        HexFormat.of().formatHex(source.getEventId().toByteArray()));
    assertThat(actual.getEventId()).matches("[0-9a-f]{64}");
    assertThat(actual.getBidsList()).containsExactlyElementsOf(IntStream.range(0, bidLevels)
        .mapToObj(level -> PriceLevel.newBuilder()
            .setPriceUnits(110_000L - 1_000L * level)
            .setQuantityShares(100L * (level + 1)).build()).toList());
    assertThat(actual.getAsksList()).containsExactlyElementsOf(IntStream.range(0, askLevels)
        .mapToObj(level -> PriceLevel.newBuilder()
            .setPriceUnits(111_000L + 1_000L * level)
            .setQuantityShares(200L * (level + 1)).build()).toList());
  }

  private static void publishPhysicalKafkaRecords(
      EmbeddedKafkaBroker broker, List<MatchingEvent> published) throws Exception {
    try (var producer = new KafkaProducer<byte[], byte[]>(Map.of(
        ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString(),
        ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName(),
        ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName()))) {
      for (int partition = 0; partition < 5; partition++) {
        final MatchingCommand barrier = fixtureBarrier(partition);
        final var result = producer.send(new ProducerRecord<>("matching.commands", partition,
            barrier.getHeader().getCommandId().getBytes(StandardCharsets.UTF_8),
            barrier.toByteArray())).get(10, TimeUnit.SECONDS);
        assertThat(result.partition()).isEqualTo(partition);
        assertThat(result.offset()).isZero();
      }
      for (int offset = 0; offset < published.size(); offset++) {
        final MatchingEvent event = published.get(offset);
        final var result = producer.send(new ProducerRecord<>("matching.events", 0,
            event.getEventId().toByteArray(), event.toByteArray())).get(10, TimeUnit.SECONDS);
        assertThat(result.partition()).isZero();
        assertThat(result.offset()).isEqualTo(offset);
      }
    }
  }

  private static List<ConsumerRecord<byte[], byte[]>> readPhysicalEvents(
      Consumer<Object, Object> broker, List<MatchingEvent> published) throws Exception {
    broker.assign(List.of(SOURCE));
    broker.seek(SOURCE, 0L);
    final var records = new ArrayList<ConsumerRecord<byte[], byte[]>>();
    final long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
    while (records.size() < published.size() && System.nanoTime() < deadline) {
      for (var observed : broker.poll(Duration.ofMillis(250))) {
        assertThat(observed.key()).isInstanceOf(byte[].class);
        assertThat(observed.value()).isInstanceOf(byte[].class);
        records.add(new ConsumerRecord<>(observed.topic(), observed.partition(),
            observed.offset(), (byte[]) observed.key(), (byte[]) observed.value()));
      }
    }
    assertThat(records).hasSize(published.size());
    for (int offset = 0; offset < records.size(); offset++) {
      final var record = records.get(offset);
      final MatchingEvent expected = published.get(offset);
      assertThat(record.offset()).isEqualTo(offset);
      assertThat(record.partition()).isZero();
      assertThat(record.key()).isEqualTo(expected.getEventId().toByteArray());
      assertThat(record.value()).isEqualTo(expected.toByteArray());
      FinalMatchingEventTransportValidator.requireKafkaRecord(
          record.key(), record.partition(),
          FinalMatchingEventEnvelope.parse(
              record.value()), 5);
    }
    return List.copyOf(records);
  }

  private static MatchingCommand fixtureBarrier(int partition) {
    final String id = UUID.nameUUIDFromBytes(
        ("barrier-" + partition).getBytes(StandardCharsets.UTF_8)).toString();
    return MatchingCommand.newBuilder()
        .setHeader(CommandHeader.newBuilder().setSchemaVersion(1).setCommandId(id)
            .setTradingSessionId(SESSION).setPartitionId(partition)
            .setArtifactIdentity(artifact()).setRoutingAlgorithmVersion(ROUTING))
        .setOpenBarrier(OpenBarrier.newBuilder()
            .setExpectedPartitionCount(5).setEventSchemaVersion(1)
            .setEventIdentityVersion(1).setMatchingImageDigest("sha256:" + "b".repeat(64)))
        .build();
  }

  private static MatchingEvent fixtureEvent(int offset) {
    final String commandId = "0198a001-0000-7000-8000-%012d".formatted(offset + 1);
    final String orderId = "0198a001-0000-7000-8001-%012d".formatted(offset + 1);
    final byte[] eventId = MatchingEventIdentityV1.eventId(
        SESSION, 0, UUID.fromString(commandId), 0);
    final var event = MatchingEvent.newBuilder()
        .setSchemaVersion(1).setIdentityVersion(1)
        .setTradingSessionId(SESSION).setPartitionId(0)
        .setEventId(ByteString.copyFrom(eventId))
        .setSourceCommandId(commandId).setSourceInputOffset(offset + 1)
        .setOutputIndex(0).setArtifactIdentity(artifact())
        .setRoutingAlgorithmVersion(ROUTING);
    final var instrument = VenueInstrument.newBuilder()
        .setVenueMic("XTAI").setSymbol("2330");
    if (offset == EVENT_COUNT - 1) {
      return event.setEventType(MatchingEventType.MATCHING_EVENT_TYPE_ORDER_CANCELLED)
          .setOrderCancelled(OrderTerminal.newBuilder().setOrderId(orderId)
              .setAccountId(ACCOUNT).setInstrument(instrument).setSide(Side.SIDE_BUY)
              .setLeavesQuantityShares(100)
              .setReason(CancellationReason.CANCELLATION_REASON_IOC_REMAINDER)).build();
    }
    final boolean bid = offset < LEVELS;
    final int level = bid ? offset : offset - LEVELS;
    return event.setEventType(MatchingEventType.MATCHING_EVENT_TYPE_ORDER_RESTED)
        .setOrderRested(OrderRested.newBuilder().setOrderId(orderId)
            .setAccountId(ACCOUNT).setInstrument(instrument)
            .setSide(bid ? Side.SIDE_BUY : Side.SIDE_SELL)
            .setRestingPriceUnits(bid ? 110_000L - 1_000L * level
                : 111_000L + 1_000L * level)
            .setLeavesQuantityShares((bid ? 100L : 200L) * (level + 1))).build();
  }

  private static ArtifactIdentity artifact() {
    return ArtifactIdentity.newBuilder()
        .setTradingDay("2026-08-17").setContentSha256(ARTIFACT_SHA).build();
  }

  private static ManagedChannel openChannel(UnifiedMarketDataGrpcServer server) {
    return ManagedChannelBuilder.forAddress("127.0.0.1", server.boundPort())
        .usePlaintext().build();
  }

  private static final class TcpSubscriber implements StreamObserver<MarketDataSnapshot> {
    private final ArrayBlockingQueue<MarketDataSnapshot> values = new ArrayBlockingQueue<>(16);
    private final AtomicReference<Throwable> failure = new AtomicReference<>();

    @Override
    public void onNext(MarketDataSnapshot value) {
      if (!values.offer(value)) {
        failure.compareAndSet(null,
            new IllegalStateException("public TCP gRPC snapshot queue overflowed"));
      }
    }

    @Override
    public void onError(Throwable error) {
      failure.set(error);
    }

    @Override
    public void onCompleted() {
      failure.compareAndSet(null,
          new IllegalStateException("public TCP gRPC stream completed unexpectedly"));
    }

    MarketDataSnapshot next() {
      try {
        final MarketDataSnapshot value = values.poll(4, TimeUnit.SECONDS);
        assertThat(failure.get()).as("asynchronous public TCP gRPC failure").isNull();
        assertThat(value).as("real TCP gRPC snapshot").isNotNull();
        return value;
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException("interrupted during TCP gRPC observation", interrupted);
      }
    }

    boolean noneWithin(Duration duration) {
      try {
        final boolean none = values.poll(duration.toMillis(), TimeUnit.MILLISECONDS) == null;
        assertThat(failure.get()).as("asynchronous public TCP gRPC failure").isNull();
        return none;
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException("interrupted during TCP gRPC negative check", interrupted);
      }
    }
  }
}
