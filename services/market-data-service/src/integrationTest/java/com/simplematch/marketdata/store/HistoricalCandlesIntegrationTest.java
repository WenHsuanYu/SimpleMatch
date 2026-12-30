package com.simplematch.marketdata.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.marketdata.store.CompletedDayProofService.FinalMatchingBoundaries;
import com.simplematch.marketdata.store.GrpcMarketDataServer.TlsIdentity;
import com.simplematch.marketdata.store.JdbcSourceLedger.Generation;
import com.simplematch.marketdata.store.MatchingEventTestHarness.FillOrder;
import com.simplematch.proto.v1.VenueInstrument;
import com.simplematch.proto.v1.marketdata.CandleInterval;
import com.simplematch.proto.v1.marketdata.HistoryCompleteness;
import com.simplematch.proto.v1.marketdata.ListCandlesRequest;
import com.simplematch.proto.v1.marketdata.ListCandlesResponse;
import com.simplematch.proto.v1.marketdata.MarketDataServiceGrpc;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.NettyChannelBuilder;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.common.Uuid;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.junit.jupiter.api.io.TempDir;

/** Real PostgreSQL 18.4 + mTLS gRPC verification for historical OHLCV ListCandles (#410). */
class HistoricalCandlesIntegrationTest {
  private static final ZoneId TAIPEI = ZoneId.of("Asia/Taipei");
  private static final LocalDate TRADING_DAY = LocalDate.of(2026, 8, 13);
  private static final String SESSION_ID = "2026-08-13-regular";
  private static final String ARTIFACT_SHA256 = "a".repeat(64);
  private static final String ROUTING_VERSION = "stable-least-loaded-v1";
  private static final String MATCHING_IMAGE = "sha256:" + "b".repeat(64);
  private static final VenueInstrument TSMC =
      VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2330").build();
  private static final VenueInstrument EMPTY_STOCK =
      VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2317").build();

  @TempDir
  Path tempDir;

  @Test
  @Timeout(120)
  void aggregatesAllGranularitiesWithSourceOrderOhlcAndSurvivesSourceRetirement() throws Exception {
    final var eventsTopicId = Uuid.randomUuid();
    final var generation = new Generation(
        UUID.randomUUID(), SESSION_ID, TRADING_DAY, ARTIFACT_SHA256, ROUTING_VERSION, 5);
    final var harness = new MatchingEventTestHarness(generation, new BookProjectionService());
    final var ledger = new JdbcSourceLedger();

    // Asia/Taipei timestamps on 2026-08-13:
    //   09:00:59.999+08:00 -> 1m bucket 09:00
    //   09:01:00.000+08:00 -> 1m bucket 09:01
    //   09:00:10.000+08:00 -> 1m bucket 09:00 (later source offset with clock regression!)
    //   09:16:00.000+08:00 -> 1m bucket 09:16 (leaves empty 09:02..09:15 -> NO fabricated buckets!)
    //   10:05:00.000+08:00 -> 1m bucket 10:05 (distinct 60m bucket!)
    final long t0900End = taipeiMs(LocalTime.of(9, 0, 59, 999_000_000));
    final long t0901Start = taipeiMs(LocalTime.of(9, 1, 0));
    final long t0900Regressed = taipeiMs(LocalTime.of(9, 0, 10));
    final long t0916 = taipeiMs(LocalTime.of(9, 16, 0));
    final long t1005 = taipeiMs(LocalTime.of(10, 5, 0));
    final long delayedProjectionMs = taipeiMs(LocalTime.of(14, 0, 0));

    final long b0900 = taipeiMs(LocalTime.of(9, 0, 0));
    final long b0901 = taipeiMs(LocalTime.of(9, 1, 0));
    final long b0916 = taipeiMs(LocalTime.of(9, 16, 0));
    final long b1005 = taipeiMs(LocalTime.of(10, 5, 0));
    final long dayBucket = TRADING_DAY.atStartOfDay(TAIPEI).toInstant().toEpochMilli();

    final String m1 = UUID.randomUUID().toString();
    final String m2 = UUID.randomUUID().toString();
    final String m3 = UUID.randomUUID().toString();
    final String m4 = UUID.randomUUID().toString();
    final String m5 = UUID.randomUUID().toString();

    try (var fixture = new MarketDataTestDatabase();
        var pool = fixture.openMigratedRuntimePool()) {
      final var completedDays = new CompletedDayProofService(pool);
      final var tradeStore = new JdbcTradeHistoryStore(pool);
      final var candleStore = new JdbcCandleQueryStore(pool, tradeStore);

      try (var tx = pool.getConnection()) {
        tx.setAutoCommit(false);
        ledger.pin(tx, new VerifiedSourceBoundary(
            generation,
            MATCHING_IMAGE,
            new VerifiedSourceBoundary.TopicInstances(Uuid.randomUuid(), eventsTopicId),
            new VerifiedSourceBoundary.OpenBarrierProof(new long[5], new byte[32])));
        tx.commit();

        harness.apply(tx, harness.rested(TSMC, m1, 100, 100_000), delayedProjectionMs);
        harness.apply(tx, harness.rested(TSMC, m2, 200, 102_000), delayedProjectionMs);
        harness.apply(tx, harness.rested(TSMC, m3, 150, 99_000), delayedProjectionMs);
        harness.apply(tx, harness.rested(TSMC, m4, 300, 105_000), delayedProjectionMs);
        harness.apply(tx, harness.rested(TSMC, m5, 400, 101_000), delayedProjectionMs);

        // Offset 5: 09:00:59.999 @ 100_000 (qty 100) — opens bucket 09:00
        harness.apply(tx, harness.trade(TSMC, FillOrder.full(m1, 100, 100_000), t0900End),
            delayedProjectionMs);
        // Offset 6: 09:01:00.000 @ 102_000 (qty 200) — minute boundary -> bucket 09:01
        harness.apply(tx, harness.trade(TSMC, FillOrder.full(m2, 200, 102_000), t0901Start),
            delayedProjectionMs);
        // Offset 7: 09:00:10.000 @ 99_000 (qty 150) — regressed into earlier bucket 09:00!
        // Source order (offset 5 < offset 7) -> bucket 09:00 opens at 100_000, closes at 99_000!
        harness.apply(tx, harness.trade(TSMC, FillOrder.full(m3, 150, 99_000), t0900Regressed),
            delayedProjectionMs);
        // Offset 8: 09:16:00.000 @ 105_000 (qty 300)
        harness.apply(tx, harness.trade(TSMC, FillOrder.full(m4, 300, 105_000), t0916),
            delayedProjectionMs);
        // Offset 9: 10:05:00.000 @ 101_000 (qty 400)
        harness.apply(tx, harness.trade(TSMC, FillOrder.full(m5, 400, 101_000), t1005),
            delayedProjectionMs);
      }

      final var serverCert = DisposableGrpcIdentity.create(tempDir, "mds-c-s", "serverAuth");
      final var clientCert = DisposableGrpcIdentity.create(tempDir, "mds-c-c", "clientAuth");
      final var subscriptions = new SnapshotSubscriptionHub(
          8, 8, new JdbcBookSnapshotStore(pool, generation)::loadCommitted);
      final var tls = new TlsIdentity(
          serverCert.certificate(), serverCert.privateKey(), clientCert.certificate());
      try (var grpc = GrpcMarketDataServer.builder(tls, subscriptions)
          .service(GrpcMarketDataService.builder(subscriptions)
              .tradeHistory(tradeStore)
              .candleQueries(candleStore)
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
          final var stub = MarketDataServiceGrpc.newBlockingStub(channel);

          // 1m candles with keyset pagination (page_size=2 -> 2 pages: [09:00, 09:01] then [09:16, 10:05]).
          final var page1 = stub.withDeadlineAfter(5, TimeUnit.SECONDS).listCandles(
              ListCandlesRequest.newBuilder()
                  .setInstrument(TSMC)
                  .setInterval(CandleInterval.CANDLE_INTERVAL_1M)
                  .setFromTradingDay(TRADING_DAY.toString())
                  .setToTradingDay(TRADING_DAY.toString())
                  .setPageSize(2)
                  .build());
          assertThat(page1.getCompleteness())
              .isEqualTo(HistoryCompleteness.HISTORY_COMPLETENESS_COMMITTED_PREFIX);
          assertThat(page1.getCandlesList()).hasSize(2);
          // Bucket 09:00: offset 5 (100_000, qty 100) then offset 7 (99_000, qty 150)
          assertThat(page1.getCandles(0).getBucketStartUnixMs()).isEqualTo(b0900);
          assertThat(page1.getCandles(0).getOpenPriceUnits()).isEqualTo(100_000L);
          assertThat(page1.getCandles(0).getHighPriceUnits()).isEqualTo(100_000L);
          assertThat(page1.getCandles(0).getLowPriceUnits()).isEqualTo(99_000L);
          assertThat(page1.getCandles(0).getClosePriceUnits()).isEqualTo(99_000L);
          assertThat(page1.getCandles(0).getVolumeShares()).isEqualTo(250L);
          assertThat(page1.getCandles(0).getTurnoverUnits()).isEqualTo("24850000");
          assertThat(page1.getCandles(0).getTradeCount()).isEqualTo(2L);
          // Bucket 09:01: offset 6 (102_000, qty 200)
          assertThat(page1.getCandles(1).getBucketStartUnixMs()).isEqualTo(b0901);
          assertThat(page1.getCandles(1).getOpenPriceUnits()).isEqualTo(102_000L);
          assertThat(page1.hasNextPageCursor()).isTrue();

          final var page2 = stub.withDeadlineAfter(5, TimeUnit.SECONDS).listCandles(
              ListCandlesRequest.newBuilder()
                  .setInstrument(TSMC)
                  .setInterval(CandleInterval.CANDLE_INTERVAL_1M)
                  .setFromTradingDay(TRADING_DAY.toString())
                  .setToTradingDay(TRADING_DAY.toString())
                  .setPageSize(2)
                  .setPageCursor(page1.getNextPageCursor())
                  .build());
          assertThat(page2.getCandlesList()).hasSize(2);
          assertThat(page2.getCandles(0).getBucketStartUnixMs()).isEqualTo(b0916);
          assertThat(page2.getCandles(1).getBucketStartUnixMs()).isEqualTo(b1005);
          assertThat(page2.hasNextPageCursor()).isFalse();

          // 5m: [09:00 (3 trades), 09:15 (1 trade), 10:05 (1 trade)]
          assertThat(queryInterval(stub, CandleInterval.CANDLE_INTERVAL_5M).getCandlesList())
              .hasSize(3)
              .satisfies(candles -> {
                assertThat(candles.get(0).getOpenPriceUnits()).isEqualTo(100_000L);
                assertThat(candles.get(0).getHighPriceUnits()).isEqualTo(102_000L);
                assertThat(candles.get(0).getLowPriceUnits()).isEqualTo(99_000L);
                assertThat(candles.get(0).getClosePriceUnits()).isEqualTo(99_000L);
                assertThat(candles.get(0).getVolumeShares()).isEqualTo(450L);
              });
          // 15m: [09:00, 09:15, 10:00]
          assertThat(queryInterval(stub, CandleInterval.CANDLE_INTERVAL_15M).getCandlesList())
              .hasSize(3);
          // 30m: [09:00 (4 trades), 10:00 (1 trade)]
          assertThat(queryInterval(stub, CandleInterval.CANDLE_INTERVAL_30M).getCandlesList())
              .hasSize(2);
          // 60m: [09:00 (4 trades), 10:00 (1 trade)]
          assertThat(queryInterval(stub, CandleInterval.CANDLE_INTERVAL_60M).getCandlesList())
              .hasSize(2);
          // 1d: 1 candle anchored to Asia/Taipei midnight with exact full-day OHLCV
          assertThat(queryInterval(stub, CandleInterval.CANDLE_INTERVAL_1D).getCandlesList())
              .singleElement().satisfies(daily -> {
                assertThat(daily.getTradingDay()).isEqualTo(TRADING_DAY.toString());
                assertThat(daily.getBucketStartUnixMs()).isEqualTo(dayBucket);
                assertThat(daily.getOpenPriceUnits()).isEqualTo(100_000L);
                assertThat(daily.getHighPriceUnits()).isEqualTo(105_000L);
                assertThat(daily.getLowPriceUnits()).isEqualTo(99_000L);
                assertThat(daily.getClosePriceUnits()).isEqualTo(101_000L);
                assertThat(daily.getVolumeShares()).isEqualTo(1150L);
                assertThat(daily.getTurnoverUnits()).isEqualTo("117150000");
                assertThat(daily.getTradeCount()).isEqualTo(5L);
              });

          // No-trade instrument produces zero fabricated candles.
          assertThat(stub.withDeadlineAfter(5, TimeUnit.SECONDS).listCandles(
              ListCandlesRequest.newBuilder()
                  .setInstrument(EMPTY_STOCK)
                  .setInterval(CandleInterval.CANDLE_INTERVAL_1D)
                  .setFromTradingDay(TRADING_DAY.toString())
                  .setToTradingDay(TRADING_DAY.toString())
                  .setPageSize(10)
                  .build()).getCandlesList()).isEmpty();

          // Invalid/unspecified interval rejected with INVALID_ARGUMENT.
          assertThatThrownBy(() -> stub.withDeadlineAfter(5, TimeUnit.SECONDS).listCandles(
              ListCandlesRequest.newBuilder()
                  .setInstrument(TSMC)
                  .setInterval(CandleInterval.CANDLE_INTERVAL_UNSPECIFIED)
                  .setFromTradingDay(TRADING_DAY.toString())
                  .setToTradingDay(TRADING_DAY.toString())
                  .setPageSize(10)
                  .build()))
              .isInstanceOf(StatusRuntimeException.class)
              .extracting(e -> ((StatusRuntimeException) e).getStatus().getCode())
              .isEqualTo(Status.Code.INVALID_ARGUMENT);

          // Finalize day, fail live consumer, retire daily source tables -> ListCandles stays FINALIZED!
          try (var tx = pool.getConnection()) {
            tx.setAutoCommit(false);
            completedDays.recordCompletedDay(tx, new FinalMatchingBoundaries(
                TRADING_DAY, SESSION_ID, eventsTopicId.toString(),
                Map.of(0, 10L, 1, 0L, 2, 0L, 3, 0L, 4, 0L)), delayedProjectionMs);
            tx.commit();
          }
          subscriptions.failAll(new IllegalStateException("Live consumer failed"));
          try (var admin = fixture.connectAdministrator()) {
            new JdbcTemplate(new SingleConnectionDataSource(admin, true))
                .execute(
                    "DELETE FROM market_data.market_data_instrument_latest;"
                        + "DELETE FROM market_data.market_data_order_book_entries;"
                        + "DELETE FROM market_data.market_data_source_inbox;"
                        + "DELETE FROM market_data.market_data_partition_progress;"
                        + "DELETE FROM market_data.market_data_generation;");
          }

          final var afterRetirement = queryInterval(stub, CandleInterval.CANDLE_INTERVAL_1D);
          assertThat(afterRetirement.getCompleteness())
              .isEqualTo(HistoryCompleteness.HISTORY_COMPLETENESS_FINALIZED);
          assertThat(afterRetirement.getCandlesList()).hasSize(1);
        } finally {
          channel.shutdownNow();
          assertThat(channel.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
      }
    }
  }

  private static ListCandlesResponse queryInterval(
      MarketDataServiceGrpc.MarketDataServiceBlockingStub stub, CandleInterval interval) {
    return stub.withDeadlineAfter(5, TimeUnit.SECONDS).listCandles(
        ListCandlesRequest.newBuilder()
            .setInstrument(TSMC)
            .setInterval(interval)
            .setFromTradingDay(TRADING_DAY.toString())
            .setToTradingDay(TRADING_DAY.toString())
            .setPageSize(100)
            .build());
  }

  private static long taipeiMs(LocalTime time) {
    return Instant.from(TRADING_DAY.atTime(time).atZone(TAIPEI)).toEpochMilli();
  }
}
