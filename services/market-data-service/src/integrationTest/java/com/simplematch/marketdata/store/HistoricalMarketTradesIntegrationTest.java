package com.simplematch.marketdata.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.marketdata.store.CompletedDayProofService.FinalMatchingBoundaries;
import com.simplematch.marketdata.store.GrpcMarketDataServer.TlsIdentity;
import com.simplematch.marketdata.store.JdbcSourceLedger.Generation;
import com.simplematch.marketdata.store.MatchingEventTestHarness.FillOrder;
import com.simplematch.proto.v1.Side;
import com.simplematch.proto.v1.VenueInstrument;
import com.simplematch.proto.v1.marketdata.HistoryCompleteness;
import com.simplematch.proto.v1.marketdata.ListTradesRequest;
import com.simplematch.proto.v1.marketdata.MarketDataServiceGrpc;
import com.simplematch.proto.v1.marketdata.SubscribeMarketDataRequest;
import com.simplematch.tools.postgresql.PostgresPrincipals.Principal;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.NettyChannelBuilder;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.common.Uuid;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;

/** Real PostgreSQL + mTLS gRPC verification for historical public market trades (#408). */
class HistoricalMarketTradesIntegrationTest {
  private static final LocalDate TRADING_DAY = LocalDate.of(2026, 8, 11);
  private static final String SESSION_ID = "2026-08-11-regular";
  private static final String ARTIFACT_SHA256 = "a".repeat(64);
  private static final String ROUTING_VERSION = "stable-least-loaded-v1";
  private static final String MATCHING_IMAGE = "sha256:" + "b".repeat(64);
  private static final VenueInstrument TSMC =
      VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2330").build();

  @TempDir
  Path tempDir;

  @Test
  @Timeout(120)
  void persistsTradesAtomicallyPaginatesInSourceOrderAndSurvivesLiveFailure() throws Exception {
    final var eventsTopicId = Uuid.randomUuid();
    final var commandsTopicId = Uuid.randomUuid();
    final var generation = new Generation(
        UUID.randomUUID(), SESSION_ID, TRADING_DAY, ARTIFACT_SHA256, ROUTING_VERSION, 5);
    final var projection = new BookProjectionService();
    final var harness = new MatchingEventTestHarness(generation, projection);
    final var ledger = new JdbcSourceLedger();

    try (var fixture = new MarketDataTestDatabase();
        var pool = fixture.openMigratedRuntimePool()) {
      final var completedDays = new CompletedDayProofService(pool);
      final var tradeStore = new JdbcTradeHistoryStore(pool);

      try (var tx = pool.getConnection()) {
        tx.setAutoCommit(false);
        ledger.pin(tx, new VerifiedSourceBoundary(
            generation,
            MATCHING_IMAGE,
            new VerifiedSourceBoundary.TopicInstances(commandsTopicId, eventsTopicId),
            new VerifiedSourceBoundary.OpenBarrierProof(new long[5], new byte[32])));
        tx.commit();

        // Rest 300 shares on buy side, then execute 3 trades with equal and regressing timestamps:
        // offset 1: t=2000 (100 shares @ 105_000)
        // offset 2: t=2000 (100 shares @ 105_000) — equal ms
        // offset 3: t=1500 (100 shares @ 105_000) — clock regression in default #406 mode
        // offset 4: duplicate of offset 1 at a different offset -> retains original occurrence!
        final String makerOrderId = UUID.randomUUID().toString();
        harness.apply(tx, harness.rested(TSMC, makerOrderId, 300, 105_000), 1000L);

        final var trade1 = harness.trade(
            TSMC, FillOrder.partial(makerOrderId, 100, 200, 105_000), 100, 2000L);
        harness.apply(tx, trade1, 2100L);
        final var trade2 = harness.trade(
            TSMC, FillOrder.partial(makerOrderId, 100, 100, 105_000), 200, 2000L);
        harness.apply(tx, trade2, 2200L);
        final var trade3 = harness.trade(
            TSMC, FillOrder.partial(makerOrderId, 100, 0, 105_000), 300, 1500L);
        harness.apply(tx, trade3, 2300L);

        // Duplicate business event at offset 4 must NOT duplicate the trade row.
        final var dupResult = harness.applyRaw(tx, trade1, 2400L);
        assertThat(dupResult.outcome()).isEqualTo(JdbcSourceLedger.Outcome.BUSINESS_REPLAY);
        assertThat(dupResult.visibleSnapshot()).isEmpty();
        tx.commit();

        // Same event_id with altered payload fails closed.
        final var conflicting = trade1.toBuilder()
            .setTradeExecuted(trade1.getTradeExecuted().toBuilder().setPriceUnits(105_001))
            .build();
        assertThatThrownBy(() -> harness.applyRaw(tx, conflicting, 2500L))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("conflicting");
        tx.rollback();

        // Restricted runtime principal cannot UPDATE or DELETE permanent trade facts.
        tx.setAutoCommit(true);
        final var runtimeJdbc = new JdbcTemplate(new SingleConnectionDataSource(tx, true));
        assertDenied(runtimeJdbc, "UPDATE market_data.market_data_trades SET price_units = 1");
        assertDenied(runtimeJdbc, "DELETE FROM market_data.market_data_trades");
        tx.setAutoCommit(false);

        // Refuse completed-day proof if any partition boundary disagrees (behind or ahead).
        final var wrongBoundaries = new FinalMatchingBoundaries(
            TRADING_DAY, SESSION_ID, eventsTopicId.toString(),
            Map.of(0, 6L, 1, 0L, 2, 0L, 3, 0L, 4, 0L));
        assertThatThrownBy(() -> completedDays.recordCompletedDay(tx, wrongBoundaries, 3000L))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("does not match final Matching boundary");
        tx.rollback();
      }

      // Start one authenticated mTLS gRPC server serving both live streams and ListTrades.
      final var serverCert = DisposableGrpcIdentity.create(tempDir, "mds-server", "serverAuth");
      final var clientCert = DisposableGrpcIdentity.create(tempDir, "mds-client", "clientAuth");
      final var subscriptions = new SnapshotSubscriptionHub(
          8, 8, new JdbcBookSnapshotStore(pool, generation)::loadCommitted);
      final var tls = new TlsIdentity(
          serverCert.certificate(), serverCert.privateKey(), clientCert.certificate());
      try (var grpc = GrpcMarketDataServer.builder(tls, subscriptions)
          .service(GrpcMarketDataService.builder(subscriptions)
              .tradeHistory(tradeStore)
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

          // Before completed-day proof, completeness must be COMMITTED_PREFIX.
          final var page1 = stub.withDeadlineAfter(5, TimeUnit.SECONDS).listTrades(
              ListTradesRequest.newBuilder()
                  .setInstrument(TSMC)
                  .setFromTradingDay(TRADING_DAY.toString())
                  .setToTradingDay(TRADING_DAY.toString())
                  .setPageSize(2)
                  .build());
          assertThat(page1.getCompleteness())
              .isEqualTo(HistoryCompleteness.HISTORY_COMPLETENESS_COMMITTED_PREFIX);
          assertThat(page1.getTradesList()).hasSize(2);
          assertThat(page1.getTrades(0).getSourceKafkaOffset()).isEqualTo(1L);
          assertThat(page1.getTrades(0).getExecutedAtUnixMs()).isEqualTo(2000L);
          assertThat(page1.getTrades(1).getSourceKafkaOffset()).isEqualTo(2L);
          assertThat(page1.getTrades(1).getExecutedAtUnixMs()).isEqualTo(2000L);
          assertThat(page1.hasNextPageCursor()).isTrue();

          final var page2 = stub.withDeadlineAfter(5, TimeUnit.SECONDS).listTrades(
              ListTradesRequest.newBuilder()
                  .setInstrument(TSMC)
                  .setFromTradingDay(TRADING_DAY.toString())
                  .setToTradingDay(TRADING_DAY.toString())
                  .setPageSize(2)
                  .setPageCursor(page1.getNextPageCursor())
                  .build());
          assertThat(page2.getTradesList()).hasSize(1);
          assertThat(page2.getTrades(0).getSourceKafkaOffset()).isEqualTo(3L);
          assertThat(page2.getTrades(0).getExecutedAtUnixMs()).isEqualTo(1500L);
          assertThat(page2.hasNextPageCursor()).isFalse();

          // Record verified completed-day proof across all 5 partitions (idempotent).
          try (var tx = pool.getConnection()) {
            tx.setAutoCommit(false);
            final var exactBoundaries = new FinalMatchingBoundaries(
                TRADING_DAY, SESSION_ID, eventsTopicId.toString(),
                Map.of(0, 5L, 1, 0L, 2, 0L, 3, 0L, 4, 0L));
            final var proof = completedDays.recordCompletedDay(tx, exactBoundaries, 3000L);
            assertThat(proof.partitions()).hasSize(5);
            assertThat(completedDays.recordCompletedDay(tx, exactBoundaries, 3001L))
                .isEqualTo(proof);
            tx.commit();
          }
          assertThat(completedDays.findCompletedDay(TRADING_DAY)).isPresent();

          // Open a live stream, then simulate fatal live consumer failure:
          // active live stream fails and new subscriptions return UNAVAILABLE,
          // while completed historical ListTrades continues succeeding over mTLS!
          final var liveStream = stub.withDeadlineAfter(5, TimeUnit.SECONDS)
              .subscribeMarketDataSnapshots(SubscribeMarketDataRequest.newBuilder()
                  .addInstruments(TSMC).build());
          assertThat(liveStream.hasNext()).isTrue();
          assertThat(liveStream.next().getLastTradeExecutedAtUnixMs()).isEqualTo(1500L);

          subscriptions.failAll(new IllegalStateException("Kafka live consumer failed"));
          assertThatThrownBy(liveStream::hasNext).isInstanceOf(StatusRuntimeException.class);
          assertThatThrownBy(() -> stub.withDeadlineAfter(5, TimeUnit.SECONDS)
              .subscribeMarketDataSnapshots(SubscribeMarketDataRequest.newBuilder()
                  .addInstruments(TSMC).build()).hasNext())
              .isInstanceOf(StatusRuntimeException.class)
              .extracting(e -> ((StatusRuntimeException) e).getStatus().getCode())
              .isEqualTo(Status.Code.UNAVAILABLE);

          // Finalized ListTrades still works with time-range filter and reports FINALIZED.
          final var finalized = stub.withDeadlineAfter(5, TimeUnit.SECONDS).listTrades(
              ListTradesRequest.newBuilder()
                  .setInstrument(TSMC)
                  .setFromTradingDay(TRADING_DAY.toString())
                  .setToTradingDay(TRADING_DAY.toString())
                  .setFromExecutedAtUnixMs(1500L)
                  .setToExecutedAtUnixMs(1500L)
                  .setPageSize(10)
                  .build());
          assertThat(finalized.getCompleteness())
              .isEqualTo(HistoryCompleteness.HISTORY_COMPLETENESS_FINALIZED);
          assertThat(finalized.getTradesList()).singleElement().satisfies(trade -> {
            assertThat(trade.getSourceKafkaOffset()).isEqualTo(3L);
            assertThat(trade.getExecutedAtUnixMs()).isEqualTo(1500L);
            assertThat(trade.getPriceUnits()).isEqualTo(105_000L);
            assertThat(trade.getQuantityShares()).isEqualTo(100L);
            assertThat(trade.getAggressorSide()).isEqualTo(Side.SIDE_SELL);
          });

          // Invalid/unbounded inputs fail fast with INVALID_ARGUMENT.
          assertThatThrownBy(() -> stub.withDeadlineAfter(5, TimeUnit.SECONDS).listTrades(
              ListTradesRequest.newBuilder()
                  .setInstrument(TSMC)
                  .setFromTradingDay(TRADING_DAY.toString())
                  .setToTradingDay(TRADING_DAY.toString())
                  .setPageSize(0)
                  .build()))
              .isInstanceOf(StatusRuntimeException.class)
              .extracting(e -> ((StatusRuntimeException) e).getStatus().getCode())
              .isEqualTo(Status.Code.INVALID_ARGUMENT);

          // Simulate daily source retirement: clear temporary generation/inbox/book tables
          // as administrator and verify permanent trades + completed-day proof survive!
          try (var admin = fixture.connectAdministrator()) {
            new JdbcTemplate(new SingleConnectionDataSource(admin, true))
                .execute(
                    "DELETE FROM market_data.market_data_instrument_latest;"
                        + "DELETE FROM market_data.market_data_order_book_entries;"
                        + "DELETE FROM market_data.market_data_source_inbox;"
                        + "DELETE FROM market_data.market_data_partition_progress;"
                        + "DELETE FROM market_data.market_data_generation;");
          }
          final var afterRetirement = stub.withDeadlineAfter(5, TimeUnit.SECONDS).listTrades(
              ListTradesRequest.newBuilder()
                  .setInstrument(TSMC)
                  .setFromTradingDay(TRADING_DAY.toString())
                  .setToTradingDay(TRADING_DAY.toString())
                  .setPageSize(10)
                  .build());
          assertThat(afterRetirement.getCompleteness())
              .isEqualTo(HistoryCompleteness.HISTORY_COMPLETENESS_FINALIZED);
          assertThat(afterRetirement.getTradesList()).hasSize(3);
          assertThat(afterRetirement.getTradesList().stream()
              .map(t -> t.getSourceKafkaOffset()).toList())
              .isEqualTo(List.of(1L, 2L, 3L));
        } finally {
          channel.shutdownNow();
          assertThat(channel.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
      }
      // Verify restricted runtime principal cannot tamper with completed-day proof either.
      try (var runtime = fixture.connect(Principal.MARKET_DATA_RUNTIME)) {
        final var runtimeJdbc = new JdbcTemplate(new SingleConnectionDataSource(runtime, true));
        assertDenied(runtimeJdbc, "DELETE FROM market_data.market_data_completed_days");
        assertDenied(runtimeJdbc, "UPDATE market_data.market_data_completed_day_partitions "
            + "SET final_next_offset = 999");
      }
    }
  }

  private static void assertDenied(JdbcTemplate jdbc, String sql) {
    assertThatThrownBy(() -> jdbc.execute(sql))
        .isInstanceOf(DataAccessException.class)
        .rootCause()
        .isInstanceOf(SQLException.class)
        .extracting(error -> ((SQLException) error).getSQLState())
        .isEqualTo("42501");
  }
}
