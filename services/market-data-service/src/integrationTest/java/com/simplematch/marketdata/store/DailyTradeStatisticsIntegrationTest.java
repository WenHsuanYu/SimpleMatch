package com.simplematch.marketdata.store;

import static org.assertj.core.api.Assertions.assertThat;

import com.simplematch.marketdata.store.GrpcMarketDataServer.TlsIdentity;
import com.simplematch.marketdata.store.JdbcSourceLedger.Generation;
import com.simplematch.marketdata.store.MatchingEventTestHarness.FillOrder;
import com.simplematch.proto.v1.VenueInstrument;
import com.simplematch.proto.v1.marketdata.MarketDataServiceGrpc;
import com.simplematch.proto.v1.marketdata.SubscribeMarketDataRequest;
import io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.NettyChannelBuilder;
import java.math.BigInteger;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.common.Uuid;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Real PostgreSQL + mTLS gRPC verification for daily trade statistics and restart recovery (#409). */
class DailyTradeStatisticsIntegrationTest {
  private static final LocalDate TRADING_DAY = LocalDate.of(2026, 8, 12);
  private static final String SESSION_ID = "2026-08-12-regular";
  private static final String ARTIFACT_SHA256 = "a".repeat(64);
  private static final String ROUTING_VERSION = "stable-least-loaded-v1";
  private static final String MATCHING_IMAGE = "sha256:" + "b".repeat(64);
  private static final VenueInstrument TSMC =
      VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2330").build();

  @TempDir
  Path tempDir;

  @Test
  @Timeout(120)
  void computesExactOhlcOverflowSafeTurnoverAndRecoversAcrossRestart() throws Exception {
    final var generation = new Generation(
        UUID.randomUUID(), SESSION_ID, TRADING_DAY, ARTIFACT_SHA256, ROUTING_VERSION, 5);
    final var projection = new BookProjectionService();
    final var harness = new MatchingEventTestHarness(generation, projection);
    final var ledger = new JdbcSourceLedger();

    // Large fixed-point prices whose cumulative turnover exceeds Long.MAX_VALUE (~9.22e18):
    // Trade 1: 500_000 shares @ 10_000_000_000_000 = 5_000_000_000_000_000_000
    // Trade 2: 500_000 shares @ 12_000_000_000_000 = 6_000_000_000_000_000_000 (same ms as Trade 1)
    // Trade 3: 200_000 shares @  9_000_000_000_000 = 1_800_000_000_000_000_000 (regressing ts)
    // Total turnover = 12_800_000_000_000_000_000 (> Long.MAX_VALUE!)
    final long openPrice = 10_000_000_000_000L;
    final long highPrice = 12_000_000_000_000L;
    final long lowPrice = 9_000_000_000_000L;
    final long postRestartPrice = 11_000_000_000_000L;

    final String maker1 = UUID.randomUUID().toString();
    final String maker2 = UUID.randomUUID().toString();
    final String maker3 = UUID.randomUUID().toString();
    final String maker4 = UUID.randomUUID().toString();

    try (var fixture = new MarketDataTestDatabase();
        var pool = fixture.openMigratedRuntimePool()) {
      try (var tx = pool.getConnection()) {
        tx.setAutoCommit(false);
        ledger.pin(tx, new VerifiedSourceBoundary(
            generation,
            MATCHING_IMAGE,
            new VerifiedSourceBoundary.TopicInstances(Uuid.randomUuid(), Uuid.randomUuid()),
            new VerifiedSourceBoundary.OpenBarrierProof(new long[5], new byte[32])));
        tx.commit();

        // Pre-trade resting orders: OHLC & last trade absent, totals zero.
        final var preTrade = harness.apply(
            tx, harness.rested(TSMC, maker1, 500_000L, openPrice), 1000L);
        assertThat(preTrade.lastTrade()).isEmpty();
        assertThat(preTrade.dailyTradeStats()).isEqualTo(BookSnapshot.DailyTradeStats.EMPTY);
        harness.apply(tx, harness.rested(TSMC, maker2, 500_000L, highPrice), 1001L);
        harness.apply(tx, harness.rested(TSMC, maker3, 200_000L, lowPrice), 1002L);
        harness.apply(tx, harness.rested(TSMC, maker4, 100_000L, postRestartPrice), 1003L);

        // Trade 1 opens at openPrice, t=5000ms.
        final var trade1 = harness.trade(TSMC, FillOrder.full(maker1, 500_000L, openPrice), 5000L);
        final var snap1 = harness.apply(tx, trade1, 5100L);
        assertThat(snap1.dailyTradeStats().openPriceUnits()).contains(openPrice);
        assertThat(snap1.dailyTradeStats().highPriceUnits()).contains(openPrice);
        assertThat(snap1.dailyTradeStats().lowPriceUnits()).contains(openPrice);
        assertThat(snap1.dailyTradeStats().tradeCount()).isEqualTo(1L);
        assertThat(snap1.lastTrade()).contains(
            new BookSnapshot.LastTrade(openPrice, 500_000L, 5000L));

        // Trade 2 at same ms (t=5000ms) sets new high and pushes turnover past Long.MAX_VALUE.
        final var trade2 = harness.trade(TSMC, FillOrder.full(maker2, 500_000L, highPrice), 5000L);
        final var snap2 = harness.apply(tx, trade2, 5200L);
        assertThat(snap2.dailyTradeStats().openPriceUnits()).contains(openPrice);
        assertThat(snap2.dailyTradeStats().highPriceUnits()).contains(highPrice);
        assertThat(snap2.dailyTradeStats().lowPriceUnits()).contains(openPrice);
        assertThat(snap2.dailyTradeStats().tradeCount()).isEqualTo(2L);
        assertThat(snap2.dailyTradeStats().cumulativeVolumeShares()).isEqualTo(1_000_000L);
        assertThat(snap2.dailyTradeStats().cumulativeTurnoverUnits())
            .isEqualTo(new BigInteger("11000000000000000000"));

        // Trade 3 has regressed timestamp (t=4500ms < 5000ms): source order still makes it latest!
        final var trade3 = harness.trade(TSMC, FillOrder.full(maker3, 200_000L, lowPrice), 4500L);
        final var snap3 = harness.apply(tx, trade3, 5300L);
        assertThat(snap3.dailyTradeStats().openPriceUnits()).contains(openPrice);
        assertThat(snap3.dailyTradeStats().highPriceUnits()).contains(highPrice);
        assertThat(snap3.dailyTradeStats().lowPriceUnits()).contains(lowPrice);
        assertThat(snap3.dailyTradeStats().cumulativeVolumeShares()).isEqualTo(1_200_000L);
        assertThat(snap3.dailyTradeStats().cumulativeTurnoverUnits())
            .isEqualTo(new BigInteger("12800000000000000000"));
        assertThat(snap3.dailyTradeStats().tradeCount()).isEqualTo(3L);
        assertThat(snap3.lastTrade()).contains(
            new BookSnapshot.LastTrade(lowPrice, 200_000L, 4500L));

        // Duplicate replay of trade2 at offset 7 must NOT double-count or mutate stats.
        final var dupResult = harness.applyRaw(tx, trade2, 5400L);
        assertThat(dupResult.outcome()).isEqualTo(JdbcSourceLedger.Outcome.BUSINESS_REPLAY);
        assertThat(dupResult.visibleSnapshot()).isEmpty();
        tx.commit();
      }

      // Simulate ordinary same-day restart: fresh BookProjectionService (empty InMemoryOrderBook)
      // hydrates committed book + stats from PostgreSQL without reset!
      final var restarted = new MatchingEventTestHarness(
          generation, new BookProjectionService(), 8L);
      try (var tx = pool.getConnection()) {
        tx.setAutoCommit(false);
        final var trade4 = harness.trade(
            TSMC, FillOrder.full(maker4, 100_000L, postRestartPrice), 6000L);
        final var snap4 = restarted.apply(tx, trade4, 6100L);
        assertThat(snap4.instrumentSequence()).isEqualTo(8L);
        assertThat(snap4.dailyTradeStats().openPriceUnits()).contains(openPrice);
        assertThat(snap4.dailyTradeStats().highPriceUnits()).contains(highPrice);
        assertThat(snap4.dailyTradeStats().lowPriceUnits()).contains(lowPrice);
        assertThat(snap4.dailyTradeStats().cumulativeVolumeShares()).isEqualTo(1_300_000L);
        assertThat(snap4.dailyTradeStats().cumulativeTurnoverUnits())
            .isEqualTo(new BigInteger("13900000000000000000"));
        assertThat(snap4.dailyTradeStats().tradeCount()).isEqualTo(4L);
        assertThat(snap4.totalBidOrderCount()).isZero();
        assertThat(snap4.totalBidQuantityShares()).isZero();
        assertThat(snap4.lastTrade()).contains(
            new BookSnapshot.LastTrade(postRestartPrice, 100_000L, 6000L));
      }

      // Verify exact wire serialization over mTLS gRPC bootstrap after restart.
      final var serverCert = DisposableGrpcIdentity.create(tempDir, "mds-stats-s", "serverAuth");
      final var clientCert = DisposableGrpcIdentity.create(tempDir, "mds-stats-c", "clientAuth");
      final var subscriptions = new SnapshotSubscriptionHub(
          8, 8, new JdbcBookSnapshotStore(pool, generation)::loadCommitted);
      final var tls = new TlsIdentity(
          serverCert.certificate(), serverCert.privateKey(), clientCert.certificate());
      try (var grpc = GrpcMarketDataServer.builder(tls, subscriptions)
          .service(GrpcMarketDataService.builder(subscriptions)
              .tradeHistory(new JdbcTradeHistoryStore(pool))
              .build())
          .start()) {
        final var ssl = GrpcSslContexts.forClient()
            .trustManager(serverCert.certificate().toFile())
            .keyManager(clientCert.certificate().toFile(), clientCert.privateKey().toFile())
            .build();
        final var channel = NettyChannelBuilder.forAddress("localhost", grpc.port())
            .sslContext(ssl)
            .build();
        try {
          final var stream = MarketDataServiceGrpc.newBlockingStub(channel)
              .withDeadlineAfter(5, TimeUnit.SECONDS)
              .subscribeMarketDataSnapshots(SubscribeMarketDataRequest.newBuilder()
                  .addInstruments(TSMC).build());
          assertThat(stream.hasNext()).isTrue();
          final var wire = stream.next();
          assertThat(wire.getHasLastTrade()).isTrue();
          assertThat(wire.getLastTradePriceUnits()).isEqualTo(postRestartPrice);
          assertThat(wire.getLastTradeQuantityShares()).isEqualTo(100_000L);
          assertThat(wire.getLastTradeExecutedAtUnixMs()).isEqualTo(6000L);
          assertThat(wire.getOpenPriceUnits()).isEqualTo(openPrice);
          assertThat(wire.getHighPriceUnits()).isEqualTo(highPrice);
          assertThat(wire.getLowPriceUnits()).isEqualTo(lowPrice);
          assertThat(wire.getCumulativeVolumeShares()).isEqualTo(1_300_000L);
          assertThat(wire.getCumulativeTurnoverUnits()).isEqualTo("13900000000000000000");
          assertThat(wire.getTradeCount()).isEqualTo(4L);
        } finally {
          channel.shutdownNow();
          assertThat(channel.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
      }
    }
  }
}
