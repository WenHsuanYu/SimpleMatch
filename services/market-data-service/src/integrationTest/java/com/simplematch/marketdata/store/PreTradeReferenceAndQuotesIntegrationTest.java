package com.simplematch.marketdata.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
import com.simplematch.proto.v1.VenueInstrument;
import com.simplematch.proto.v1.marketdata.GetMarketDataSnapshotRequest;
import com.simplematch.proto.v1.marketdata.ListInstrumentsRequest;
import com.simplematch.proto.v1.marketdata.MarketDataServiceGrpc;
import com.simplematch.proto.v1.marketdata.MarketDataSnapshot;
import com.simplematch.proto.v1.marketdata.SubscribeMarketDataRequest;
import com.simplematch.tools.postgresql.PostgresPrincipals.Principal;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.StreamObserver;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.common.Uuid;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * Real PostgreSQL 18.4 + mTLS gRPC verification for MDS public reference, pre-trade quotes,
 * source-order previous close, display price fallback, and change math (#411).
 */
class PreTradeReferenceAndQuotesIntegrationTest {
  private static final LocalDate DAY_OLD = LocalDate.of(2026, 8, 10);
  private static final LocalDate DAY_PREV = LocalDate.of(2026, 8, 11);
  private static final LocalDate DAY_TODAY = LocalDate.of(2026, 8, 12);
  private static final String ROUTING_VERSION = "stable-least-loaded-v1";
  private static final String MATCHING_IMAGE = "sha256:" + "b".repeat(64);
  private static final VenueInstrument TSMC =
      VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2330").build();
  private static final VenueInstrument HON_HAI =
      VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2317").build();
  private static final VenueInstrument OTC_STOCK =
      VenueInstrument.newBuilder().setVenueMic("ROCO").setSymbol("6488").build();
  private static final VenueInstrument INELIGIBLE =
      VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("9999").build();

  @TempDir
  Path tempDir;

  @Test
  @Timeout(120)
  void servesPublicReferencePreTradeQuotesPreviousCloseFallbackAndLiveChangeMath()
      throws Exception {
    final byte[] todayArtifactBytes = buildApprovedArtifact(DAY_TODAY);
    final String todayArtifactSha = ArtifactChecksum.sha256(todayArtifactBytes);
    final var todayGeneration = new Generation(
        UUID.randomUUID(), "2026-08-12-regular", DAY_TODAY,
        todayArtifactSha, ROUTING_VERSION, 5);
    final var projection = new BookProjectionService();
    final var ledger = new JdbcSourceLedger();

    try (var fixture = new MarketDataTestDatabase();
        var pool = fixture.openMigratedRuntimePool()) {
      final var completedDays = new CompletedDayProofService(pool);

      // Seed TWO prior completed days:
      // - DAY_OLD (2026-08-10): HON_HAI traded @ 180_000 (must NOT leak across DAY_PREV!)
      // - DAY_PREV (2026-08-11): TSMC had 2 trades where offset 3 has an EARLIER timestamp than
      //   offset 2 -> Previous Close MUST be offset 3's price (1_020_000), NOT max timestamp!
      //   HON_HAI had NO trades on DAY_PREV -> Previous Close MUST be absent (not DAY_OLD's).
      //   OTC_STOCK had NO trades on any prior day -> Previous Close MUST be absent.
      final var oldGen = new Generation(
          UUID.randomUUID(), "2026-08-10-regular", DAY_OLD, "c".repeat(64), ROUTING_VERSION, 5);
      final var prevGen = new Generation(
          UUID.randomUUID(), "2026-08-11-regular", DAY_PREV, "d".repeat(64), ROUTING_VERSION, 5);
      final var oldTopicId = Uuid.randomUuid();
      final var prevTopicId = Uuid.randomUuid();
      final var todayTopicId = Uuid.randomUuid();

      try (var tx = pool.getConnection()) {
        tx.setAutoCommit(false);
        ledger.pin(tx, new VerifiedSourceBoundary(
            oldGen,
            MATCHING_IMAGE,
            new VerifiedSourceBoundary.TopicInstances(Uuid.randomUuid(), oldTopicId),
            new VerifiedSourceBoundary.OpenBarrierProof(new long[5], new byte[32])));
        tx.commit();
        final var oldHarness = new MatchingEventTestHarness(oldGen, projection);
        final String oldOrder = UUID.randomUUID().toString();
        oldHarness.apply(tx, oldHarness.rested(HON_HAI, oldOrder, 100, 180_000), 1_000L);
        oldHarness.apply(tx, oldHarness.trade(
            HON_HAI, FillOrder.full(oldOrder, 100, 180_000), 1_786_320_000_000L), 1_001L);
        completedDays.recordCompletedDay(tx, new FinalMatchingBoundaries(
            DAY_OLD, oldGen.tradingSessionId(), oldTopicId.toString(),
            Map.of(0, 2L, 1, 0L, 2, 0L, 3, 0L, 4, 0L)), 1_002L);
        tx.commit();
      }

      // Retire DAY_OLD through the authorized non-runtime transition (history persists!).
      retireCompletedDay(fixture, DAY_OLD);
      try (var tx = pool.getConnection()) {
        tx.setAutoCommit(false);
        ledger.pin(tx, new VerifiedSourceBoundary(
            prevGen,
            MATCHING_IMAGE,
            new VerifiedSourceBoundary.TopicInstances(Uuid.randomUuid(), prevTopicId),
            new VerifiedSourceBoundary.OpenBarrierProof(new long[5], new byte[32])));
        tx.commit();
        final var prevHarness = new MatchingEventTestHarness(prevGen, projection);
        final String m1 = UUID.randomUUID().toString();
        final String m2 = UUID.randomUUID().toString();
        prevHarness.apply(tx, prevHarness.rested(TSMC, m1, 100, 1_010_000), 2_000L);
        prevHarness.apply(tx, prevHarness.rested(TSMC, m2, 100, 1_020_000), 2_001L);
        // Offset 2: later wall-clock timestamp (13:30:00) @ 1_010_000
        prevHarness.apply(tx, prevHarness.trade(
            TSMC, FillOrder.full(m1, 100, 1_010_000), 1_786_426_200_000L), 2_002L);
        // Offset 3: regressed timestamp (13:29:50) @ 1_020_000 — LAST in source order!
        prevHarness.apply(tx, prevHarness.trade(
            TSMC, FillOrder.full(m2, 100, 1_020_000), 1_786_426_190_000L), 2_003L);
        completedDays.recordCompletedDay(tx, new FinalMatchingBoundaries(
            DAY_PREV, prevGen.tradingSessionId(), prevTopicId.toString(),
            Map.of(0, 4L, 1, 0L, 2, 0L, 3, 0L, 4, 0L)), 2_004L);
        tx.commit();
      }

      // Retire DAY_PREV through the authorized non-runtime transition before DAY_TODAY pins.
      retireCompletedDay(fixture, DAY_PREV);
      try (var tx = pool.getConnection()) {
        tx.setAutoCommit(false);
        ledger.pin(tx, new VerifiedSourceBoundary(
            todayGeneration,
            MATCHING_IMAGE,
            new VerifiedSourceBoundary.TopicInstances(Uuid.randomUuid(), todayTopicId),
            new VerifiedSourceBoundary.OpenBarrierProof(new long[5], new byte[32])));
        tx.commit();
      }

      final var catalog = PublicReferenceCatalog.fromBytes(
          todayArtifactBytes, todayGeneration, pool, Duration.ofSeconds(2));
      final var snapshotStore = new JdbcBookSnapshotStore(
          pool, todayGeneration, Duration.ofSeconds(2));
      final var tradeStore = new JdbcTradeHistoryStore(pool);
      final var candleStore = new JdbcCandleQueryStore(pool, tradeStore);
      final var subscriptions = new SnapshotSubscriptionHub(
          16, 8, () -> snapshotStore.loadCommittedWithPreTrade(catalog));

      final var serverCert = DisposableGrpcIdentity.create(tempDir, "mds-r-s", "serverAuth");
      final var clientCert = DisposableGrpcIdentity.create(tempDir, "mds-r-c", "clientAuth");
      final var tls = new TlsIdentity(
          serverCert.certificate(), serverCert.privateKey(), clientCert.certificate());
      final var service = GrpcMarketDataService.builder(subscriptions)
          .tradeHistory(tradeStore)
          .candleQueries(candleStore)
          .snapshotStore(snapshotStore)
          .referenceCatalog(catalog)
          .build();
      try (var grpc = GrpcMarketDataServer.builder(tls, subscriptions)
          .service(service)
          .start()) {
        final var ssl = GrpcSslContexts.forClient()
            .trustManager(serverCert.certificate().toFile())
            .keyManager(clientCert.certificate().toFile(), clientCert.privateKey().toFile())
            .build();
        final var channel = NettyChannelBuilder.forAddress("localhost", grpc.port())
            .sslContext(ssl)
            .build();
        try {
          final var blocking = MarketDataServiceGrpc.newBlockingStub(channel);
          final var async = MarketDataServiceGrpc.newStub(channel);

          // 1. ListInstruments: bounded keyset pagination across eligible instruments only
          // Order: (ROCO, 6488), (XTAI, 2317), (XTAI, 2330). Ineligible 9999 excluded!
          final var page1 = blocking.withDeadlineAfter(5, TimeUnit.SECONDS).listInstruments(
              ListInstrumentsRequest.newBuilder()
                  .setTradingDay(DAY_TODAY.toString())
                  .setPageSize(2)
                  .build());
          assertThat(page1.getInstrumentsList()).hasSize(2);
          assertThat(page1.getInstruments(0).getInstrument()).isEqualTo(OTC_STOCK);
          assertThat(page1.getInstruments(0).hasPreviousClosePriceUnits()).isFalse();
          assertThat(page1.getInstruments(1).getInstrument()).isEqualTo(HON_HAI);
          // Must NOT inherit DAY_OLD close when DAY_PREV had no trades for HON_HAI!
          assertThat(page1.getInstruments(1).hasPreviousClosePriceUnits()).isFalse();
          assertThat(page1.hasNextPageCursor()).isTrue();

          final var page2 = blocking.withDeadlineAfter(5, TimeUnit.SECONDS).listInstruments(
              ListInstrumentsRequest.newBuilder()
                  .setTradingDay(DAY_TODAY.toString())
                  .setPageSize(2)
                  .setPageCursor(page1.getNextPageCursor())
                  .build());
          assertThat(page2.getInstrumentsList()).singleElement().satisfies(tsmcRef -> {
            assertThat(tsmcRef.getInstrument()).isEqualTo(TSMC);
            assertThat(tsmcRef.getMarketRuleId()).isEqualTo("TW_EQ");
            assertThat(tsmcRef.getReferencePriceUnits()).isEqualTo(1_000_000L);
            assertThat(tsmcRef.getLowerPriceLimitUnits()).isEqualTo(900_000L);
            assertThat(tsmcRef.getUpperPriceLimitUnits()).isEqualTo(1_100_000L);
            // Source-order previous close from DAY_PREV (offset 3 = 1_020_000), distinct from ref!
            assertThat(tsmcRef.hasPreviousClosePriceUnits()).isTrue();
            assertThat(tsmcRef.getPreviousClosePriceUnits()).isEqualTo(1_020_000L);
          });
          assertThat(page2.hasNextPageCursor()).isFalse();

          // Venue filter returns only ROCO eligible instruments.
          final var rocoOnly = blocking.withDeadlineAfter(5, TimeUnit.SECONDS).listInstruments(
              ListInstrumentsRequest.newBuilder()
                  .setTradingDay(DAY_TODAY.toString())
                  .setVenueMic("ROCO")
                  .setPageSize(10)
                  .build());
          assertThat(rocoOnly.getInstrumentsList()).singleElement()
              .extracting(item -> item.getInstrument().getSymbol())
              .isEqualTo("6488");

          // Wrong trading day -> NOT_FOUND; invalid page_size -> INVALID_ARGUMENT.
          assertThatThrownBy(() -> blocking.withDeadlineAfter(5, TimeUnit.SECONDS).listInstruments(
              ListInstrumentsRequest.newBuilder()
                  .setTradingDay(DAY_PREV.toString())
                  .setPageSize(10)
                  .build()))
              .isInstanceOf(StatusRuntimeException.class)
              .extracting(e -> ((StatusRuntimeException) e).getStatus().getCode())
              .isEqualTo(Status.Code.NOT_FOUND);
          assertThatThrownBy(() -> blocking.withDeadlineAfter(5, TimeUnit.SECONDS).listInstruments(
              ListInstrumentsRequest.newBuilder()
                  .setTradingDay(DAY_TODAY.toString())
                  .setPageSize(0)
                  .build()))
              .isInstanceOf(StatusRuntimeException.class)
              .extracting(e -> ((StatusRuntimeException) e).getStatus().getCode())
              .isEqualTo(Status.Code.INVALID_ARGUMENT);

          // 2. Pre-trade unary GetMarketDataSnapshot:
          // TSMC has previous close -> display_price = previous_close (1_020_000), no trade facts.
          final var tsmcPreTrade = blocking.withDeadlineAfter(5, TimeUnit.SECONDS)
              .getMarketDataSnapshot(GetMarketDataSnapshotRequest.newBuilder()
                  .setInstrument(TSMC).build());
          assertThat(tsmcPreTrade.getInstrumentSequence()).isZero();
          assertThat(tsmcPreTrade.getSourceKafkaOffset()).isEqualTo(-1L);
          assertThat(tsmcPreTrade.getReferencePriceUnits()).isEqualTo(1_000_000L);
          assertThat(tsmcPreTrade.getLowerPriceLimitUnits()).isEqualTo(900_000L);
          assertThat(tsmcPreTrade.getUpperPriceLimitUnits()).isEqualTo(1_100_000L);
          assertThat(tsmcPreTrade.getPreviousClosePriceUnits()).isEqualTo(1_020_000L);
          assertThat(tsmcPreTrade.getDisplayPriceUnits()).isEqualTo(1_020_000L);
          assertThat(tsmcPreTrade.getLastTradePriceUnits()).isZero();
          assertThat(tsmcPreTrade.hasLastTradeExecutedAtUnixMs()).isFalse();
          assertThat(tsmcPreTrade.hasOpenPriceUnits()).isFalse();
          assertThat(tsmcPreTrade.hasChangePriceUnits()).isFalse();
          assertThat(tsmcPreTrade.hasChangePercent()).isFalse();
          assertThat(tsmcPreTrade.getTradeCount()).isZero();

          // HON_HAI has no DAY_PREV close -> display_price falls back to today's reference price!
          final var honHaiPreTrade = blocking.withDeadlineAfter(5, TimeUnit.SECONDS)
              .getMarketDataSnapshot(GetMarketDataSnapshotRequest.newBuilder()
                  .setInstrument(HON_HAI).build());
          assertThat(honHaiPreTrade.hasPreviousClosePriceUnits()).isFalse();
          assertThat(honHaiPreTrade.getReferencePriceUnits()).isEqualTo(200_000L);
          assertThat(honHaiPreTrade.getDisplayPriceUnits()).isEqualTo(200_000L);
          assertThat(honHaiPreTrade.hasChangePriceUnits()).isFalse();

          // Ineligible instrument -> NOT_FOUND.
          assertThatThrownBy(() -> blocking.withDeadlineAfter(5, TimeUnit.SECONDS)
              .getMarketDataSnapshot(GetMarketDataSnapshotRequest.newBuilder()
                  .setInstrument(INELIGIBLE).build()))
              .isInstanceOf(StatusRuntimeException.class)
              .extracting(e -> ((StatusRuntimeException) e).getStatus().getCode())
              .isEqualTo(Status.Code.NOT_FOUND);

          // 3. Streaming SubscribeMarketDataSnapshots: receives pre-trade bootstrap (seq 0),
          // then advances cleanly to live trade with exact change/change_percent vs TODAY's ref!
          final BlockingQueue<MarketDataSnapshot> stream = new LinkedBlockingQueue<>();
          async.subscribeMarketDataSnapshots(
              SubscribeMarketDataRequest.newBuilder().addInstruments(TSMC).build(),
              new StreamObserver<>() {
                @Override
                public void onNext(MarketDataSnapshot value) {
                  stream.add(value);
                }

                @Override
                public void onError(Throwable t) {}

                @Override
                public void onCompleted() {}
              });

          final var bootstrap = stream.poll(5, TimeUnit.SECONDS);
          assertThat(bootstrap).isNotNull();
          assertThat(bootstrap.getInstrumentSequence()).isZero();
          assertThat(bootstrap.getDisplayPriceUnits()).isEqualTo(1_020_000L);
          assertThat(bootstrap.hasChangePriceUnits()).isFalse();

          // Apply resting order + first actual trade on DAY_TODAY @ 1_035_000:
          // Change vs TODAY's reference (1_000_000) = +35_000 (+3.5000%), NOT vs prev close!
          final var todayHarness = new MatchingEventTestHarness(todayGeneration, projection);
          try (var tx = pool.getConnection()) {
            tx.setAutoCommit(false);
            final String todayOrder = UUID.randomUUID().toString();
            final var s1 = todayHarness.apply(
                tx, todayHarness.rested(TSMC, todayOrder, 500, 1_035_000), 3_000L);
            subscriptions.publish(s1);
            final var s2 = todayHarness.apply(
                tx, todayHarness.trade(
                    TSMC, FillOrder.full(todayOrder, 500, 1_035_000), 1_786_500_000_000L), 3_001L);
            subscriptions.publish(s2);
          }

          final var afterRest = stream.poll(5, TimeUnit.SECONDS);
          assertThat(afterRest).isNotNull();
          assertThat(afterRest.getInstrumentSequence()).isEqualTo(1L);
          assertThat(afterRest.getDisplayPriceUnits()).isEqualTo(1_020_000L);
          assertThat(afterRest.hasChangePriceUnits()).isFalse();

          final var afterTrade = stream.poll(5, TimeUnit.SECONDS);
          assertThat(afterTrade).isNotNull();
          assertThat(afterTrade.getInstrumentSequence()).isEqualTo(2L);
          assertThat(afterTrade.getLastTradePriceUnits()).isEqualTo(1_035_000L);
          assertThat(afterTrade.getDisplayPriceUnits()).isEqualTo(1_035_000L);
          assertThat(afterTrade.getReferencePriceUnits()).isEqualTo(1_000_000L);
          assertThat(afterTrade.getPreviousClosePriceUnits()).isEqualTo(1_020_000L);
          assertThat(afterTrade.getChangePriceUnits()).isEqualTo(35_000L);
          assertThat(afterTrade.getChangePercent()).isEqualTo("3.5000");

          // Unary GetMarketDataSnapshot reflects the same live trade and change values.
          final var unaryAfterTrade = blocking.withDeadlineAfter(5, TimeUnit.SECONDS)
              .getMarketDataSnapshot(GetMarketDataSnapshotRequest.newBuilder()
                  .setInstrument(TSMC).build());
          assertThat(unaryAfterTrade.getInstrumentSequence()).isEqualTo(2L);
          assertThat(unaryAfterTrade.getDisplayPriceUnits()).isEqualTo(1_035_000L);
          assertThat(unaryAfterTrade.getChangePriceUnits()).isEqualTo(35_000L);
          assertThat(unaryAfterTrade.getChangePercent()).isEqualTo("3.5000");
        } finally {
          channel.shutdownNow();
          assertThat(channel.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
      }
    }
  }

  private static void retireCompletedDay(MarketDataTestDatabase fixture, LocalDate day)
      throws Exception {
    try (var migrator = fixture.connect(Principal.MARKET_DATA_MIGRATOR)) {
      migrator.setAutoCommit(false);
      DailyMarketDataTransition.retireCompletedDay(migrator, day);
      migrator.commit();
    }
  }

  private static byte[] buildApprovedArtifact(LocalDate day) {
    final var metadata = new ArtifactMetadata(
        1,
        ArtifactReleaseState.FINAL,
        day,
        ROUTING_VERSION,
        List.of(new SourceProvenance(
            "twse-daily", "https://example.invalid/twse", day, 1_786_500_000_000L,
            "a".repeat(64))));
    final var rules = new MarketRules(
        "tw-v1",
        "TWD",
        List.of(new MarketRule("TW_EQ", 1000, "TW_EQ_TICKS")),
        List.of(new TickTableDefinition("TW_EQ_TICKS", List.of(
            new TickBandDefinition(null, 100L)))));
    final var tsmcRef = new InstrumentRef("XTAI", "2330");
    final var honHaiRef = new InstrumentRef("XTAI", "2317");
    final var otcRef = new InstrumentRef("ROCO", "6488");
    final var ineligibleRef = new InstrumentRef("XTAI", "9999");
    final var snapshot = new MarketSnapshot(List.of(
        ArtifactInstrument.eligible(
            tsmcRef, "TW_EQ", new ArtifactInstrument.PriceBand(1_000_000L, 900_000L, 1_100_000L)),
        ArtifactInstrument.eligible(
            honHaiRef, "TW_EQ", new ArtifactInstrument.PriceBand(200_000L, 180_000L, 220_000L)),
        ArtifactInstrument.eligible(
            otcRef, "TW_EQ", new ArtifactInstrument.PriceBand(500_000L, 450_000L, 550_000L)),
        ArtifactInstrument.unsupported(ineligibleRef, "SUSPENDED")));
    final var routing = new RoutingPolicy(
        ROUTING_VERSION,
        5,
        List.of(
            new RoutingAssignment(tsmcRef, 0),
            new RoutingAssignment(honHaiRef, 1),
            new RoutingAssignment(otcRef, 2)));
    return new MarketReferenceArtifactCodec().write(
        new MarketReferenceArtifact(metadata, rules, snapshot, routing));
  }
}
