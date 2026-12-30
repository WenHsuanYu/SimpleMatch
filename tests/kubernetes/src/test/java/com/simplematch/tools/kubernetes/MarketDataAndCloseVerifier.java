package com.simplematch.tools.kubernetes;

import com.simplematch.proto.v1.marketdata.MarketDataSnapshot;
import com.simplematch.tools.riskmatchinge2e.MarketDataSnapshotObserver;
import io.fabric8.kubernetes.client.LocalPortForward;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import tools.jackson.databind.ObjectMapper;

/**
 * 驗證 Market Data（PG 快照 + mTLS gRPC 50053）、Trading Query 查詢，以及收盤後未成交掛單過期與帳務釋放.
 */
public final class MarketDataAndCloseVerifier {

  private static final String MARKET_DATA_LATEST_SQL =
      """
      SELECT l.instrument_sequence,
             l.source_offset_value,
             l.snapshot_payload,
             p.expected_next_offset,
             EXISTS (
               SELECT 1 FROM market_data.market_data_source_inbox i
               WHERE i.partition_id = l.source_partition_id
                 AND i.offset_value = l.source_offset_value
                 AND i.event_id = l.source_event_id
                 AND i.generation_id = l.generation_id
             ) AS inbox_found
      FROM market_data.market_data_instrument_latest l
      JOIN market_data.market_data_partition_progress p
        ON p.partition_id = l.source_partition_id
       AND p.generation_id = l.generation_id
      WHERE l.venue_mic = ? AND l.symbol = ?
      """;

  private static final String EXPIRED_ORDER_SQL =
      """
      SELECT p.status AS order_status,
             r.status AS reservation_status,
             r.remaining_quantity,
             r.reserved_notional
      FROM persistence.matching_order_projections p
      JOIN account_service.account_reservations r ON r.order_id = p.order_id
      WHERE p.order_id = ?::uuid
      """;

  private static final ObjectMapper JSON = new ObjectMapper();

  private final KubernetesScenarioContext context;

  /** Defines MarketDataAndCloseVerifier. */
  public MarketDataAndCloseVerifier(KubernetesScenarioContext context) {
    this.context = Objects.requireNonNull(context, "context");
  }

  /** 驗證 PG 行情快照與 source inbox 一致，並實際以 mTLS 呼叫 market-data-service gRPC（50053）比對快照. */
  public void verifyMarketDataGrpc(
      Connection pg, String venueMic, String symbol, Duration budget) throws Exception {
    context.requireSingleReadyPod("market-data-service");
    final Instant deadline = Instant.now().plus(budget);
    final MarketDataSnapshot committed = awaitCommittedSnapshot(pg, venueMic, symbol, deadline);

    final Map<String, byte[]> clientTls =
        context.readSecretBytes("market-data-service-grpc-client");
    final Path tlsDir = Files.createTempDirectory("simplematch-mds-client-");
    Files.setPosixFilePermissions(tlsDir, PosixFilePermissions.fromString("rwx------"));
    try (LocalPortForward grpcPort = context.forwardService("market-data-service", 50053)) {
      final Path ca = Files.write(tlsDir.resolve("ca.crt"), clientTls.get("ca.crt"));
      final Path cert = Files.write(tlsDir.resolve("tls.crt"), clientTls.get("tls.crt"));
      final Path key = Files.write(tlsDir.resolve("tls.key"), clientTls.get("tls.key"));
      Files.setPosixFilePermissions(key, PosixFilePermissions.fromString("rw-------"));

      final MarketDataSnapshot observed = MarketDataSnapshotObserver.observeTls(
          new MarketDataSnapshotObserver.Endpoint("127.0.0.1", grpcPort.getLocalPort()),
          new MarketDataSnapshotObserver.Instrument(venueMic, symbol),
          remaining(deadline),
          new MarketDataSnapshotObserver.ClientTlsIdentity(ca, cert, key));

      if (!committed.getIsSnapshot() || committed.getBidsCount() > 5 || committed.getAsksCount(
          ) > 5) {
        throw new IllegalStateException("Invalid MarketData snapshot invariants: " + committed);
      }
      if (observed.getReferencePriceUnits() <= 0
          || observed.getLowerPriceLimitUnits() <= 0
          || observed.getUpperPriceLimitUnits() <= 0
          || observed.getDisplayPriceUnits() <= 0) {
        throw new IllegalStateException(
            "gRPC MarketDataSnapshot is missing catalog-derived pricing fields: " + observed);
      }
      final MarketDataSnapshot.Builder normalizedObserved =
          observed.toBuilder()
              .clearReferencePriceUnits()
              .clearLowerPriceLimitUnits()
              .clearUpperPriceLimitUnits()
              .clearPreviousClosePriceUnits()
              .clearChangePriceUnits()
              .clearChangePercent();
      if (!committed.hasDisplayPriceUnits()) {
        normalizedObserved.clearDisplayPriceUnits();
      }
      if (!committed.equals(normalizedObserved.build())) {
        throw new IllegalStateException(
            "gRPC MarketDataSnapshot diverged from PostgreSQL committed snapshot");
      }
    } finally {
      Files.deleteIfExists(tlsDir.resolve("ca.crt"));
      Files.deleteIfExists(tlsDir.resolve("tls.crt"));
      Files.deleteIfExists(tlsDir.resolve("tls.key"));
      Files.deleteIfExists(tlsDir);
    }
  }

  /**
   * Verifies historical public trades and daily OHLCV candles via mTLS gRPC (:50053) and returns
   * the committed execution timestamp of the first matching trade for cross-service equality checks.
   */
  public long verifyMarketDataHistoryAndCandles(
      MarketDataSnapshotObserver.DayQuery query,
      long expectedPriceUnits,
      long expectedQuantityShares,
      Duration budget) throws Exception {
    context.requireSingleReadyPod("market-data-service");
    final Instant deadline = Instant.now().plus(budget);
    final long[] executedAt = new long[1];
    withMdsTlsClient(
        (endpoint, identity) -> {
          final var trades =
              MarketDataSnapshotObserver.listTradesTls(
                  endpoint, query, remaining(deadline), identity);
          if (trades.getTradesCount() < 1) {
            throw new IllegalStateException(
                "Expected >= 1 historical trade for " + query + ", got 0");
          }
          final var trade = trades.getTrades(0);
          if (trade.getPriceUnits() != expectedPriceUnits
              || trade.getQuantityShares() != expectedQuantityShares
              || trade.getExecutedAtUnixMs() <= 0L) {
            throw new IllegalStateException("Unexpected MDS historical trade facts: " + trade);
          }
          executedAt[0] = trade.getExecutedAtUnixMs();
          final var candles =
              MarketDataSnapshotObserver.listDailyCandlesTls(
                  endpoint, query, remaining(deadline), identity);
          if (candles.getCandlesCount() < 1) {
            throw new IllegalStateException(
                "Expected >= 1 daily OHLCV candle for " + query + ", got 0");
          }
        });
    return executedAt[0];
  }

  /** Verifies Day-2 pre-trade MDS snapshot has empty book, zero stats, and prior-day close. */
  public void verifyPreTradeSnapshot(
      MarketDataSnapshotObserver.Instrument instrument,
      long expectedPreviousCloseUnits,
      Duration budget) throws Exception {
    context.requireSingleReadyPod("market-data-service");
    final Instant deadline = Instant.now().plus(budget);
    withMdsTlsClient(
        (endpoint, identity) -> {
          final MarketDataSnapshot snapshot =
              MarketDataSnapshotObserver.getSnapshotTls(
                  endpoint, instrument, remaining(deadline), identity);
          if (snapshot.getBidsCount() != 0
              || snapshot.getAsksCount() != 0
              || snapshot.getTradeCount() != 0
              || snapshot.getCumulativeVolumeShares() != 0) {
            throw new IllegalStateException(
                "Day-2 pre-trade snapshot was not empty/zeroed: " + snapshot);
          }
          if (snapshot.getPreviousClosePriceUnits() != expectedPreviousCloseUnits) {
            throw new IllegalStateException(
                "Day-2 pre-trade previousClosePriceUnits "
                    + snapshot.getPreviousClosePriceUnits()
                    + " != expected Day-1 close " + expectedPreviousCloseUnits);
          }
        });
  }

  /** Target account, order, and trading day for Trading Query execution-history verification. */
  public record ExecutionHistoryTarget(UUID accountId, UUID orderId, String tradingDay) {
    public ExecutionHistoryTarget {
      Objects.requireNonNull(accountId, "accountId");
      Objects.requireNonNull(orderId, "orderId");
      Objects.requireNonNull(tradingDay, "tradingDay");
    }
  }

  /**
   * Verifies a historical execution remains authorized and queryable via Trading Query and returns
   * its committed {@code executedAtUnixMs} for cross-service timestamp equality checks (#404).
   */
  public long awaitQueryExecutionHistory(
      ExecutionHistoryTarget target, String bearerToken, Duration budget) throws Exception {
    Objects.requireNonNull(target, "target");
    final Instant deadline = Instant.now().plus(budget);
    try (LocalPortForward queryPort = context.forwardService("trading-query", 8086);
         HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build()) {
      final URI uri = URI.create(
          "http://127.0.0.1:" + queryPort.getLocalPort()
              + "/api/v1/accounts/" + target.accountId()
              + "/executions?from=" + target.tradingDay()
              + "&to=" + target.tradingDay());
      while (Instant.now().isBefore(deadline)) {
        final HttpRequest req = HttpRequest.newBuilder(uri)
            .timeout(Duration.ofSeconds(5))
            .header("Authorization", "Bearer " + bearerToken)
            .GET()
            .build();
        final HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
        if (resp.statusCode() == 200) {
          final var data = JSON.readTree(resp.body()).path("data");
          for (var item : data) {
            if (target.orderId().toString().equals(item.path("order").path("orderId").asString())) {
              final long executedAt = item.path("source").path("executedAtUnixMs").asLong();
              if (executedAt > 0L) {
                return executedAt;
              }
            }
          }
        }
        Thread.sleep(250);
      }
    }
    throw new IllegalStateException(
        "Trading Query execution history did not include order " + target.orderId()
            + " within " + budget);
  }

  @FunctionalInterface
  private interface MdsTlsAction {
    void run(
        MarketDataSnapshotObserver.Endpoint endpoint,
        MarketDataSnapshotObserver.ClientTlsIdentity identity) throws Exception;
  }

  private void withMdsTlsClient(MdsTlsAction action) throws Exception {
    final Map<String, byte[]> clientTls =
        context.readSecretBytes("market-data-service-grpc-client");
    final Path tlsDir = Files.createTempDirectory("simplematch-mds-client-");
    Files.setPosixFilePermissions(tlsDir, PosixFilePermissions.fromString("rwx------"));
    try (LocalPortForward grpcPort = context.forwardService("market-data-service", 50053)) {
      final Path ca = Files.write(tlsDir.resolve("ca.crt"), clientTls.get("ca.crt"));
      final Path cert = Files.write(tlsDir.resolve("tls.crt"), clientTls.get("tls.crt"));
      final Path key = Files.write(tlsDir.resolve("tls.key"), clientTls.get("tls.key"));
      Files.setPosixFilePermissions(key, PosixFilePermissions.fromString("rw-------"));
      action.run(
          new MarketDataSnapshotObserver.Endpoint("127.0.0.1", grpcPort.getLocalPort()),
          new MarketDataSnapshotObserver.ClientTlsIdentity(ca, cert, key));
    } finally {
      Files.deleteIfExists(tlsDir.resolve("ca.crt"));
      Files.deleteIfExists(tlsDir.resolve("tls.crt"));
      Files.deleteIfExists(tlsDir.resolve("tls.key"));
      Files.deleteIfExists(tlsDir);
    }
  }

  /** Defines QueryAccessSpec. */
  public record QueryAccessSpec(
      String principalId,
      List<UUID> accountIds,
      String credentialId,
      String rawBearerToken) {
    public QueryAccessSpec {
      Objects.requireNonNull(principalId, "principalId");
      accountIds = List.copyOf(Objects.requireNonNull(accountIds, "accountIds"));
      Objects.requireNonNull(credentialId, "credentialId");
      Objects.requireNonNull(rawBearerToken, "rawBearerToken");
    }
  }

  /** 透過 trading-query 管理介面開通 DB-backed Query Principal 與 Bearer Credential. */
  public void provisionQueryAccess(
      String queryOperatorToken, QueryAccessSpec spec, Duration budget) throws Exception {
    Objects.requireNonNull(spec, "spec");
    final String sha256Hex =
        HexFormat.of()
            .formatHex(
                MessageDigest.getInstance("SHA-256")
                    .digest(spec.rawBearerToken().getBytes(StandardCharsets.US_ASCII)));
    try (LocalPortForward queryPort = context.forwardService("trading-query", 8086);
         HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build()) {
      final String base = "http://127.0.0.1:" + queryPort.getLocalPort() + "/internal/security";
      final String principalBody =
          JSON.writeValueAsString(
              Map.of(
                  "status",
                  "ACTIVE",
                  "operationsRead",
                  true,
                  "accountGrants",
                  spec.accountIds().stream().map(UUID::toString).toList()));
      final HttpResponse<String> principalResp =
          http.send(
              HttpRequest.newBuilder(URI.create(base + "/principals/" + spec.principalId()))
                  .timeout(budget)
                  .header("X-SimpleMatch-Operator-Token", queryOperatorToken)
                  .header("Content-Type", "application/json")
                  .PUT(HttpRequest.BodyPublishers.ofString(principalBody))
                  .build(),
              HttpResponse.BodyHandlers.ofString());
      if (principalResp.statusCode() != 200) {
        throw new IllegalStateException(
            "Failed to provision Query principal ("
                + principalResp.statusCode()
                + "): "
                + principalResp.body());
      }
      final String credBody =
          JSON.writeValueAsString(
              Map.of(
                  "principalId",
                  spec.principalId(),
                  "sha256",
                  sha256Hex,
                  "enabled",
                  true,
                  "expiresAt",
                  Instant.now().plus(Duration.ofHours(1)).toString()));
      final HttpResponse<String> credResp =
          http.send(
              HttpRequest.newBuilder(URI.create(base + "/credentials/" + spec.credentialId()))
                  .timeout(budget)
                  .header("X-SimpleMatch-Operator-Token", queryOperatorToken)
                  .header("Content-Type", "application/json")
                  .PUT(HttpRequest.BodyPublishers.ofString(credBody))
                  .build(),
              HttpResponse.BodyHandlers.ofString());
      if (credResp.statusCode() != 200) {
        throw new IllegalStateException(
            "Failed to provision Query credential ("
                + credResp.statusCode()
                + "): "
                + credResp.body());
      }
    }
  }

  /** 驗證 Trading Query 可查得已成交訂單（待轉為 query.proto gRPC 50054 時僅需替換此處 client）. */
  public void awaitQueryExecution(UUID orderId, String bearerToken,
      Duration budget) throws Exception {
    final Instant deadline = Instant.now().plus(budget);
    try (LocalPortForward queryPort = context.forwardService("trading-query", 8086);
         HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build()) {
      final URI uri = URI.create(
          "http://127.0.0.1:" + queryPort.getLocalPort() + "/api/v1/orders/" + orderId);
      while (Instant.now().isBefore(deadline)) {
        final HttpRequest req = HttpRequest.newBuilder(uri)
            .timeout(Duration.ofSeconds(5))
            .header("Authorization", "Bearer " + bearerToken)
            .GET()
            .build();
        final HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
        if (resp.statusCode() == 200 && resp.body().contains(orderId.toString())) {
          return;
        }
        Thread.sleep(250);
      }
    }
    throw new IllegalStateException("Trading Query did not serve order " + orderId
        + " within " + budget);
  }

  /** 執行收盤並等待 Trade Ledger 與 Account 消費者雙雙收斂至 EXPIRED + RESERVATION_STATUS_RELEASED. */
  public void closeTradingDayAndVerifyExpiration(
      String operatorToken,
      Connection pg,
      UUID openRestingOrderId,
      Duration budget) throws Exception {
    final Instant deadline = Instant.now().plus(budget);
    try (LocalPortForward mgmt = context.forwardService("quickfix-gateway", 8080);
         HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build()) {
      final HttpRequest req = HttpRequest.newBuilder(
              URI.create("http://127.0.0.1:" + mgmt.getLocalPort() + "/operations/close-day"))
          .timeout(Duration.ofSeconds(10))
          .header("X-SimpleMatch-Operator-Token", operatorToken)
          .header("Content-Type", "application/json")
          .POST(HttpRequest.BodyPublishers.ofString(
              "{\"actor\":\"k8s-acceptance\",\"reason\":\"close trading day\"}"))
          .build();
      final HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
      final var body = resp.statusCode() < 400 ? JSON.readTree(resp.body()) : null;
      if (body == null
          || !body.path("accepted").asBoolean()
          || !"CLOSED".equals(body.path("gateState").asString())) {
        throw new IllegalStateException("Gateway closeDay rejected (" + resp.statusCode()
            + "): " + resp.body());
      }
    }

    final JdbcClient db = JdbcClient.create(new SingleConnectionDataSource(pg, true));
    while (Instant.now().isBefore(deadline)) {
      final boolean expired =
          db.sql(EXPIRED_ORDER_SQL)
              .param(openRestingOrderId.toString())
              .query((rs, rowNum) ->
                  "EXPIRED".equals(rs.getString("order_status"))
                      && "RESERVATION_STATUS_RELEASED".equals(rs.getString("reservation_status"))
                      && rs.getLong("remaining_quantity") == 0
                      && rs.getBigDecimal("reserved_notional").signum() == 0)
              .optional()
              .orElse(false);
      if (expired) {
        FixOrderFlowVerifier.assertZeroQuarantines(pg);
        return;
      }
      Thread.sleep(250);
    }
    throw new IllegalStateException(
        "Open order " + openRestingOrderId
            + " did not expire and release reservation within " + budget);
  }

  private static MarketDataSnapshot awaitCommittedSnapshot(
      Connection pg, String venueMic, String symbol, Instant deadline) throws Exception {
    final JdbcClient db = JdbcClient.create(new SingleConnectionDataSource(pg, true));
    while (Instant.now().isBefore(deadline)) {
      final Optional<byte[]> payload =
          db.sql(MARKET_DATA_LATEST_SQL)
              .params(venueMic, symbol)
              .query((rs, rowNum) -> {
                if (rs.getLong("instrument_sequence") <= 0) {
                  return null;
                }
                final boolean inboxFound = rs.getBoolean("inbox_found");
                final long sourceOffset = rs.getLong("source_offset_value");
                final long expectedNext = rs.getLong("expected_next_offset");
                if (!inboxFound || expectedNext <= sourceOffset) {
                  throw new IllegalStateException(
                      "MarketData latest snapshot inconsistent with inbox/progress");
                }
                return rs.getBytes("snapshot_payload");
              })
              .optional()
              .filter(Objects::nonNull);
      if (payload.isPresent()) {
        return MarketDataSnapshot.parseFrom(payload.get());
      }
      Thread.sleep(250);
    }
    throw new IllegalStateException("MarketData snapshot not committed for " + venueMic + "/"
        + symbol);
  }

  private static Duration remaining(Instant deadline) {
    final Duration left = Duration.between(Instant.now(), deadline);
    if (left.isNegative() || left.isZero()) {
      throw new IllegalStateException("Market data & close budget exhausted");
    }
    return left;
  }
}
