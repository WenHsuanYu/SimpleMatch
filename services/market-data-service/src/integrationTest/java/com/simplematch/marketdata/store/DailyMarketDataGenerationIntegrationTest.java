package com.simplematch.marketdata.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.config.SimpleMatchUuids;
import com.simplematch.marketdata.store.CompletedDayProofService.FinalMatchingBoundaries;
import com.simplematch.marketdata.store.GrpcMarketDataServer.TlsIdentity;
import com.simplematch.marketdata.store.JdbcSourceLedger.Generation;
import com.simplematch.marketdata.store.MatchingEventTestHarness.FillOrder;
import com.simplematch.marketreference.ArtifactChecksum;
import com.simplematch.marketreference.ArtifactInstrument;
import com.simplematch.marketreference.ArtifactMetadata;
import com.simplematch.marketreference.ArtifactReleaseState;
import com.simplematch.marketreference.InstrumentRef;
import com.simplematch.marketreference.MarketReferenceArtifact;
import com.simplematch.marketreference.MarketReferenceArtifactCodec;
import com.simplematch.marketreference.MarketRule;
import com.simplematch.marketreference.MarketRules;
import com.simplematch.marketreference.MarketSnapshot;
import com.simplematch.marketreference.RoutingAssignment;
import com.simplematch.marketreference.RoutingPolicy;
import com.simplematch.marketreference.SourceProvenance;
import com.simplematch.marketreference.TickBandDefinition;
import com.simplematch.marketreference.TickTableDefinition;
import com.simplematch.proto.v1.ArtifactIdentity;
import com.simplematch.proto.v1.VenueInstrument;
import com.simplematch.proto.v1.marketdata.CandleInterval;
import com.simplematch.proto.v1.marketdata.GetMarketDataSnapshotRequest;
import com.simplematch.proto.v1.marketdata.HistoryCompleteness;
import com.simplematch.proto.v1.marketdata.ListCandlesRequest;
import com.simplematch.proto.v1.marketdata.ListTradesRequest;
import com.simplematch.proto.v1.marketdata.MarketDataServiceGrpc;
import com.simplematch.proto.v1.marketdata.MarketDataSnapshot;
import com.simplematch.proto.v1.matching.CommandHeader;
import com.simplematch.proto.v1.matching.MatchingCommand;
import com.simplematch.proto.v1.matching.OpenBarrier;
import com.simplematch.tools.postgresql.PostgresPrincipals.Principal;
import io.grpc.ManagedChannel;
import io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.NettyChannelBuilder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.testcontainers.kafka.KafkaContainer;

/**
 * Real Kafka 4.4.0 + PostgreSQL 18.4 + mTLS gRPC verification for #385 daily Market Data
 * generation transitions, same-day restart preservation, previous-close/no-trade fallback,
 * retained history after old topic deletion, and unknown/stale source refusal.
 */
class DailyMarketDataGenerationIntegrationTest {
  private static final String COMMANDS = "matching.commands";
  private static final String EVENTS = "matching.events";
  private static final String ROUTING_VERSION = "stable-least-loaded-v1";
  private static final String IMAGE = "sha256:" + "b".repeat(64);
  private static final LocalDate DAY_ONE = LocalDate.of(2026, 8, 17);
  private static final LocalDate DAY_TWO = LocalDate.of(2026, 8, 18);
  private static final long DAY_ONE_TRADE_MS = 1_786_930_200_000L; // 2026-08-17T09:30:00+08:00
  private static final VenueInstrument TSMC =
      VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2330").build();
  private static final VenueInstrument HON_HAI =
      VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2317").build();

  @TempDir Path tempDir;

  @Test
  @Timeout(180)
  void transitionsToFreshApprovedDayPreservingHistorySameDayRecoveryAndRefusingUnknownSource()
      throws Exception {
    final byte[] dayOneBytes = buildArtifact(DAY_ONE, 1_000_000L, 200_000L);
    final Path dayOnePath = tempDir.resolve("day1-market-reference.json");
    Files.write(dayOnePath, dayOneBytes);
    final var dayOneGen =
        new Generation(
            SimpleMatchUuids.uuidV7(),
            "2026-08-17-regular",
            DAY_ONE,
            ArtifactChecksum.sha256(dayOneBytes),
            ROUTING_VERSION,
            5);
    assertThat(dayOneGen.id().version()).isEqualTo(7);

    final byte[] dayTwoBytes = buildArtifact(DAY_TWO, 1_050_000L, 210_000L);
    final Path dayTwoPath = tempDir.resolve("day2-market-reference.json");
    Files.write(dayTwoPath, dayTwoBytes);
    final var dayTwoGen =
        new Generation(
            SimpleMatchUuids.uuidV7(),
            "2026-08-18-regular",
            DAY_TWO,
            ArtifactChecksum.sha256(dayTwoBytes),
            ROUTING_VERSION,
            5);
    assertThat(dayTwoGen.id().version()).isEqualTo(7);

    final var serverCert = DisposableGrpcIdentity.create(tempDir, "mds-day-s", "serverAuth");
    final var clientCert = DisposableGrpcIdentity.create(tempDir, "mds-day-c", "clientAuth");
    final var tls =
        new TlsIdentity(serverCert.certificate(), serverCert.privateKey(), clientCert.certificate());
    final var listener =
        new MarketDataRuntime.Listener(0, tls, new MarketDataRuntime.SubscriberBudget(32, 8));

    try (var fixture = new MarketDataTestDatabase();
        var pool = fixture.openMigratedRuntimePool();
        var kafka = new KafkaContainer("apache/kafka:4.4.0")) {
      kafka.start();
      final String bootstrap = kafka.getBootstrapServers();
      final var txManager = new DataSourceTransactionManager(pool);
      final var completedDays = new CompletedDayProofService(pool);

      // --- Day 1: fresh topics, Open Barriers, start runtime, rest + trade on TSMC ---
      final String dayOneEventsTopicId;
      try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
        createFreshTopics(admin);
        publishOpenBarriers(bootstrap, dayOneGen);
        dayOneEventsTopicId = topicId(admin, EVENTS);
      }

      final var dayOneSource = runtimeSource(bootstrap, "mds-day1", dayOneGen, dayOnePath);
      final String restingOrderId = SimpleMatchUuids.uuidV7().toString();
      try (var runtime =
          MarketDataRuntime.start(dayOneSource, listener, txManager, Duration.ofSeconds(60))) {
        publishDayOneEvents(bootstrap, dayOneGen, restingOrderId);
        final ManagedChannel ch = mtlsChannel(runtime.port(), serverCert, clientCert);
        try {
          final var stub = MarketDataServiceGrpc.newBlockingStub(ch);
          Awaitility.await()
              .atMost(Duration.ofSeconds(20))
              .untilAsserted(() -> {
                final MarketDataSnapshot snap =
                    stub.withDeadlineAfter(5, TimeUnit.SECONDS)
                        .getMarketDataSnapshot(
                            GetMarketDataSnapshotRequest.newBuilder().setInstrument(TSMC).build());
                assertThat(snap.getTradeCount()).isEqualTo(1L);
                assertThat(snap.getLastTradePriceUnits()).isEqualTo(1_020_000L);
                assertThat(snap.getBidsList()).hasSize(1);
                assertThat(snap.getBids(0).getQuantityShares()).isEqualTo(50L);
              });
        } finally {
          ch.shutdownNow();
          assertThat(ch.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
      }

      // Same-day ordinary restart preserves original generation, book, stats, and checkpoints.
      try (var restarted =
          MarketDataRuntime.start(dayOneSource, listener, txManager, Duration.ofSeconds(60))) {
        final ManagedChannel ch = mtlsChannel(restarted.port(), serverCert, clientCert);
        try {
          final var stub = MarketDataServiceGrpc.newBlockingStub(ch);
          final MarketDataSnapshot snap =
              stub.withDeadlineAfter(5, TimeUnit.SECONDS)
                  .getMarketDataSnapshot(
                      GetMarketDataSnapshotRequest.newBuilder().setInstrument(TSMC).build());
          assertThat(snap.getTradingSessionId()).isEqualTo(dayOneGen.tradingSessionId());
          assertThat(snap.getTradeCount()).isEqualTo(1L);
          assertThat(snap.getLastTradePriceUnits()).isEqualTo(1_020_000L);
          assertThat(snap.getBidsList()).hasSize(1);
          assertThat(snap.getBids(0).getQuantityShares()).isEqualTo(50L);
        } finally {
          ch.shutdownNow();
          assertThat(ch.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
      }

      // Premature retirement before CompletedDayProof MUST fail closed.
      try (var migrator = fixture.connect(Principal.MARKET_DATA_MIGRATOR)) {
        migrator.setAutoCommit(false);
        assertThatThrownBy(() -> DailyMarketDataTransition.retireCompletedDay(migrator, DAY_ONE))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("completed-day proof is missing");
        migrator.rollback();
      }

      // Record durable Day-1 completed-day proof matching final Matching boundaries.
      try (var runtimeConn = pool.getConnection()) {
        runtimeConn.setAutoCommit(false);
        completedDays.recordCompletedDay(
            runtimeConn,
            new FinalMatchingBoundaries(
                DAY_ONE,
                dayOneGen.tradingSessionId(),
                dayOneEventsTopicId,
                Map.of(0, 2L, 1, 0L, 2, 0L, 3, 0L, 4, 0L)),
            DAY_ONE_TRADE_MS + 10_000L);
        runtimeConn.commit();
      }

      // Runtime principal MUST NOT retire daily generation tables.
      try (var runtimeConn = pool.getConnection()) {
        runtimeConn.setAutoCommit(false);
        assertThatThrownBy(() -> DailyMarketDataTransition.retireCompletedDay(runtimeConn, DAY_ONE))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("non-runtime maintenance principal");
        runtimeConn.rollback();
      }

      // Authorized non-runtime retirement clears transient daily tables while preserving history.
      try (var migrator = fixture.connect(Principal.MARKET_DATA_MIGRATOR)) {
        migrator.setAutoCommit(false);
        final var retired = DailyMarketDataTransition.retireCompletedDay(migrator, DAY_ONE);
        assertThat(retired.generationId()).isEqualTo(dayOneGen.id());
        assertThat(retired.eventsTopicId()).isEqualTo(dayOneEventsTopicId);
        migrator.commit();
      }

      // Delete Day-1 Kafka topics completely and recreate fresh Day-2 topics + Open Barriers.
      final String dayTwoEventsTopicId;
      try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
        recreateTopics(admin);
        publishOpenBarriers(bootstrap, dayTwoGen);
        dayTwoEventsTopicId = topicId(admin, EVENTS);
        assertThat(dayTwoEventsTopicId).isNotEqualTo(dayOneEventsTopicId);
      }

      // Refusal of stale day or duplicate completed-day generation/topic identities.
      final var ledger = new JdbcSourceLedger();
      try (var runtimeConn = pool.getConnection()) {
        runtimeConn.setAutoCommit(false);
        assertThatThrownBy(
                () ->
                    ledger.pin(
                        runtimeConn,
                        new VerifiedSourceBoundary(
                            new Generation(
                                SimpleMatchUuids.uuidV7(),
                                "2026-08-17-replay",
                                DAY_ONE,
                                dayOneGen.artifactSha256(),
                                ROUTING_VERSION,
                                5),
                            IMAGE,
                            new VerifiedSourceBoundary.TopicInstances(
                                Uuid.randomUuid(), Uuid.randomUuid()),
                            new VerifiedSourceBoundary.OpenBarrierProof(
                                new long[5], new byte[32]))))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("on or before completed trading day");
        runtimeConn.rollback();

        assertThatThrownBy(
                () ->
                    ledger.pin(
                        runtimeConn,
                        new VerifiedSourceBoundary(
                            dayTwoGen,
                            IMAGE,
                            new VerifiedSourceBoundary.TopicInstances(
                                Uuid.randomUuid(), Uuid.fromString(dayOneEventsTopicId)),
                            new VerifiedSourceBoundary.OpenBarrierProof(
                                new long[5], new byte[32]))))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("cannot reuse a completed day");
        runtimeConn.rollback();
      }

      // --- Day 2: fresh generation, empty book, fallback quotes, retained history ---
      final var dayTwoSource = runtimeSource(bootstrap, "mds-day2", dayTwoGen, dayTwoPath);
      try (var dayTwoRuntime =
          MarketDataRuntime.start(dayTwoSource, listener, txManager, Duration.ofSeconds(60))) {
        final ManagedChannel ch = mtlsChannel(dayTwoRuntime.port(), serverCert, clientCert);
        try {
          final var stub = MarketDataServiceGrpc.newBlockingStub(ch);

          // TSMC traded Day 1 @ 1_020_000 -> Day 2 empty book, zero stats, prev close = 1_020_000
          final MarketDataSnapshot tsmcPreTrade =
              stub.withDeadlineAfter(5, TimeUnit.SECONDS)
                  .getMarketDataSnapshot(
                      GetMarketDataSnapshotRequest.newBuilder().setInstrument(TSMC).build());
          assertThat(tsmcPreTrade.getTradingSessionId()).isEqualTo(dayTwoGen.tradingSessionId());
          assertThat(tsmcPreTrade.getBidsList()).isEmpty();
          assertThat(tsmcPreTrade.getAsksList()).isEmpty();
          assertThat(tsmcPreTrade.getTradeCount()).isZero();
          assertThat(tsmcPreTrade.getCumulativeVolumeShares()).isZero();
          assertThat(tsmcPreTrade.getHasLastTrade()).isFalse();
          assertThat(tsmcPreTrade.getReferencePriceUnits()).isEqualTo(1_050_000L);
          assertThat(tsmcPreTrade.getPreviousClosePriceUnits()).isEqualTo(1_020_000L);
          assertThat(tsmcPreTrade.getDisplayPriceUnits()).isEqualTo(1_020_000L);

          // HON_HAI had no Day-1 trade -> absent prev close, display uses Day-2 reference
          final MarketDataSnapshot honHaiPreTrade =
              stub.withDeadlineAfter(5, TimeUnit.SECONDS)
                  .getMarketDataSnapshot(
                      GetMarketDataSnapshotRequest.newBuilder().setInstrument(HON_HAI).build());
          assertThat(honHaiPreTrade.getBidsList()).isEmpty();
          assertThat(honHaiPreTrade.getTradeCount()).isZero();
          assertThat(honHaiPreTrade.hasPreviousClosePriceUnits()).isFalse();
          assertThat(honHaiPreTrade.getReferencePriceUnits()).isEqualTo(210_000L);
          assertThat(honHaiPreTrade.getDisplayPriceUnits()).isEqualTo(210_000L);

          // Day-1 trades & OHLCV remain queryable after Day-1 Kafka topic deletion!
          final var trades =
              stub.withDeadlineAfter(5, TimeUnit.SECONDS)
                  .listTrades(
                      ListTradesRequest.newBuilder()
                          .setInstrument(TSMC)
                          .setFromTradingDay(DAY_ONE.toString())
                          .setToTradingDay(DAY_ONE.toString())
                          .setPageSize(10)
                          .build());
          assertThat(trades.getCompleteness())
              .isEqualTo(HistoryCompleteness.HISTORY_COMPLETENESS_FINALIZED);
          assertThat(trades.getTradesList()).hasSize(1);
          assertThat(trades.getTrades(0).getPriceUnits()).isEqualTo(1_020_000L);
          assertThat(trades.getTrades(0).getQuantityShares()).isEqualTo(50L);

          final var candles =
              stub.withDeadlineAfter(5, TimeUnit.SECONDS)
                  .listCandles(
                      ListCandlesRequest.newBuilder()
                          .setInstrument(TSMC)
                          .setInterval(CandleInterval.CANDLE_INTERVAL_1D)
                          .setFromTradingDay(DAY_ONE.toString())
                          .setToTradingDay(DAY_ONE.toString())
                          .setPageSize(10)
                          .build());
          assertThat(candles.getCompleteness())
              .isEqualTo(HistoryCompleteness.HISTORY_COMPLETENESS_FINALIZED);
          assertThat(candles.getCandlesList()).hasSize(1);
          assertThat(candles.getCandles(0).getClosePriceUnits()).isEqualTo(1_020_000L);
        } finally {
          ch.shutdownNow();
          assertThat(ch.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
      }

      // Unknown / foreign Kafka topic replacement after Day 2 pin MUST fail closed before gRPC.
      try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
        recreateTopics(admin);
        publishOpenBarriers(bootstrap, dayTwoGen);
      }
      assertThatThrownBy(
              () ->
                  MarketDataRuntime.start(
                      dayTwoSource, listener, txManager, Duration.ofSeconds(30)))
          .isInstanceOf(IllegalStateException.class);
    }
  }

  private static MarketDataRuntime.Source runtimeSource(
      String bootstrap, String groupId, Generation generation, Path artifactPath) {
    return new MarketDataRuntime.Source(
        new MarketDataRuntime.KafkaConnection(bootstrap, groupId, Duration.ofSeconds(15)),
        generation,
        IMAGE,
        artifactPath);
  }

  private static ManagedChannel mtlsChannel(
      int port, DisposableGrpcIdentity serverCert, DisposableGrpcIdentity clientCert)
      throws Exception {
    return NettyChannelBuilder.forAddress("localhost", port)
        .sslContext(
            GrpcSslContexts.forClient()
                .trustManager(serverCert.certificate().toFile())
                .keyManager(
                    clientCert.certificate().toFile(), clientCert.privateKey().toFile())
                .build())
        .build();
  }

  private static void createFreshTopics(Admin admin) throws Exception {
    admin
        .createTopics(
            List.of(new NewTopic(COMMANDS, 5, (short) 1), new NewTopic(EVENTS, 5, (short) 1)))
        .all()
        .get(30, TimeUnit.SECONDS);
  }

  private static void recreateTopics(Admin admin) throws Exception {
    admin.deleteTopics(List.of(COMMANDS, EVENTS)).all().get(30, TimeUnit.SECONDS);
    Awaitility.await()
        .atMost(Duration.ofSeconds(30))
        .untilAsserted(() -> {
          final var names = admin.listTopics().names().get(10, TimeUnit.SECONDS);
          assertThat(names).doesNotContain(COMMANDS, EVENTS);
        });
    createFreshTopics(admin);
  }

  private static String topicId(Admin admin, String name) throws Exception {
    return admin.describeTopics(List.of(name)).allTopicNames().get(15, TimeUnit.SECONDS)
        .get(name)
        .topicId()
        .toString();
  }

  private static void publishOpenBarriers(String bootstrap, Generation generation)
      throws Exception {
    try (var producer =
        new KafkaProducer<byte[], byte[]>(
            Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class))) {
      for (int p = 0; p < generation.partitionCount(); p++) {
        final String commandId = SimpleMatchUuids.uuidV7().toString();
        final var command =
            MatchingCommand.newBuilder()
                .setHeader(
                    CommandHeader.newBuilder()
                        .setCommandId(commandId)
                        .setTradingSessionId(generation.tradingSessionId())
                        .setPartitionId(p)
                        .setRoutingAlgorithmVersion(generation.routingAlgorithmVersion())
                        .setArtifactIdentity(
                            ArtifactIdentity.newBuilder()
                                .setTradingDay(generation.artifactDay().toString())
                                .setContentSha256(generation.artifactSha256())))
                .setOpenBarrier(
                    OpenBarrier.newBuilder()
                        .setExpectedPartitionCount(generation.partitionCount())
                        .setEventSchemaVersion(1)
                        .setMatchingImageDigest(IMAGE))
                .build();
        producer
            .send(
                new ProducerRecord<>(
                    COMMANDS,
                    p,
                    commandId.getBytes(StandardCharsets.UTF_8),
                    command.toByteArray()))
            .get(15, TimeUnit.SECONDS);
      }
      producer.flush();
    }
  }

  private static void publishDayOneEvents(
      String bootstrap, Generation generation, String restingOrderId) throws Exception {
    final var harness = new MatchingEventTestHarness(generation, new BookProjectionService(), 1L);
    final var rested = harness.rested(TSMC, restingOrderId, 100L, 1_020_000L);
    final var trade =
        harness.trade(TSMC, FillOrder.partial(restingOrderId, 50L, 50L, 1_020_000L), 50L,
            DAY_ONE_TRADE_MS);
    try (var producer =
        new KafkaProducer<byte[], byte[]>(
            Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class))) {
      producer
          .send(
              new ProducerRecord<>(
                  EVENTS, 0, rested.getEventId().toByteArray(), rested.toByteArray()))
          .get(15, TimeUnit.SECONDS);
      producer
          .send(
              new ProducerRecord<>(
                  EVENTS, 0, trade.getEventId().toByteArray(), trade.toByteArray()))
          .get(15, TimeUnit.SECONDS);
      producer.flush();
    }
  }

  private static byte[] buildArtifact(LocalDate day, long tsmcRefPrice, long honHaiRefPrice) {
    final var metadata =
        new ArtifactMetadata(
            1,
            ArtifactReleaseState.FINAL,
            day,
            ROUTING_VERSION,
            List.of(
                new SourceProvenance(
                    "twse-daily",
                    "https://example.invalid/twse",
                    day,
                    DAY_ONE_TRADE_MS,
                    "a".repeat(64))));
    final var rules =
        new MarketRules(
            "tw-v1",
            "TWD",
            List.of(new MarketRule("TW_EQ", 1000, "TW_EQ_TICKS")),
            List.of(
                new TickTableDefinition(
                    "TW_EQ_TICKS", List.of(new TickBandDefinition(null, 100L)))));
    final var tsmcRef = new InstrumentRef("XTAI", "2330");
    final var honHaiRef = new InstrumentRef("XTAI", "2317");
    final var snapshot =
        new MarketSnapshot(
            List.of(
                ArtifactInstrument.eligible(
                    tsmcRef,
                    "TW_EQ",
                    new ArtifactInstrument.PriceBand(
                        tsmcRefPrice, tsmcRefPrice - 100_000L, tsmcRefPrice + 100_000L)),
                ArtifactInstrument.eligible(
                    honHaiRef,
                    "TW_EQ",
                    new ArtifactInstrument.PriceBand(
                        honHaiRefPrice, honHaiRefPrice - 20_000L, honHaiRefPrice + 20_000L))));
    final var routing =
        new RoutingPolicy(
            ROUTING_VERSION,
            5,
            List.of(new RoutingAssignment(tsmcRef, 0), new RoutingAssignment(honHaiRef, 1)));
    return new MarketReferenceArtifactCodec()
        .write(new MarketReferenceArtifact(metadata, rules, snapshot, routing));
  }
}
