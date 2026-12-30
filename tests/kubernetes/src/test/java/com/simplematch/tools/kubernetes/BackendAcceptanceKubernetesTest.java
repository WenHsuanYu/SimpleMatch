package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import com.simplematch.quickfixgateway.fix.PreparedFixSubmission.FixReceipt;
import com.simplematch.tools.kubernetes.FixOrderFlowVerifier.CrossingTradeEvidence;
import com.simplematch.tools.kubernetes.FixOrderFlowVerifier.LiveRestingOrder;
import com.simplematch.tools.kubernetes.KubernetesScenarioContext.ScenarioRun;
import com.simplematch.tools.kubernetes.MatchingRecoveryVerifier.CancelReceipt;
import com.simplematch.tools.kubernetes.MatchingRecoveryVerifier.CancelledOrderView;
import com.simplematch.tools.kubernetes.MatchingRecoveryVerifier.FaultMode;
import com.simplematch.tools.kubernetes.MatchingRecoveryVerifier.RecoveryOutcome;
import com.simplematch.tools.kubernetes.MatchingRecoveryVerifier.RestingOrder;
import com.simplematch.tools.kubernetes.TwoSessionLifecycleVerifier.DayTransitionSpec;
import com.simplematch.tools.kubernetes.TwoSessionLifecycleVerifier.DayTwoAccountSpec;
import com.simplematch.tools.kubernetes.WorkloadRecoveryVerifier.ReplacementMode;
import com.simplematch.tools.riskmatchinge2e.MarketDataSnapshotObserver;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientBuilder;
import io.fabric8.kubernetes.client.LocalPortForward;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.SecureRandom;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * SimpleMatch K8s 端對端驗收入口（#387 / #376 / #404）：
 * 1. Day 1 開市 + Account gRPC 預置額度與庫存 + 雙邊買賣成交；
 * 2. 送出未撤單的掛單 → 強制驅逐 Matching Pod → 重新開市並用同一 FIX Session 撤單復原；
 * 3. Trade Ledger 重啟游標復原；
 * 4. Gateway 重啟後於同本機埠重建轉發、重新開市並驗證 PG 持久化 FIX Session 重播與冪等；
 * 5. Market Data mTLS gRPC（50053）快照／歷史成交／日 K + Trading Query 查詢 + 授權手動收盤驗證 EXPIRED；
 * 6. #408 完成日證明 + Day 1 → Day 2 授權切換（保留長生命週期 PG/Kafka/Connect，KIP-875 停/啟 Debezium）；
 * 7. Day 2 驗證 Account 額度自動重置與庫存延續、Query 歷史成交跨時間戳一致、MDS 空簿與前日收盤價；
 * 8. Day 2 手動開市與全新每日 FIX Session 雙邊成交收斂。
 */
@Tag("kubernetes-live")
final class BackendAcceptanceKubernetesTest {

  private static final String VENUE_MIC = "XTAI";
  private static final String SYMBOL = "2330";
  private static final String LIMIT_PRICE = "1000";
  private static final long LIMIT_PRICE_UNITS = Long.parseLong(LIMIT_PRICE) * 10_000L;
  private static final long BOARD_LOT_SHARES = 1000L;
  private static final long ACCOUNT_LIMIT_NOTIONAL_TWD = 100_000_000L;
  private static final long ACCOUNT_LIMIT_NOTIONAL_UNITS = ACCOUNT_LIMIT_NOTIONAL_TWD * 10_000L;
  private static final String MATCHING_GROUP = "persistence-matching-events";
  private static final String MATCHING_EVENTS_TOPIC = "matching.events";
  private static final UUID BUYER_ACCOUNT_ID =
      UUID.fromString("00000000-0000-0000-0000-000000000101");
  private static final UUID SELLER_ACCOUNT_ID =
      UUID.fromString("00000000-0000-0000-0000-000000000102");

  @Test
  void verifiesBackendBusinessAndRecoveryContracts() throws Exception {
    final String namespace = envOrDefault("SIMPLEMATCH_K8S_NAMESPACE", "simplematch-local");
    final String runId = envOrDefault("SIMPLEMATCH_RUN_ID", UUID.randomUUID().toString());
    final Path fixStateDir = Files.createTempDirectory("simplematch-fix-state-");
    Files.setPosixFilePermissions(fixStateDir, PosixFilePermissions.fromString("rwx------"));

    try (KubernetesClient k8s = new KubernetesClientBuilder().build();
        var context = new KubernetesScenarioContext(k8s, new ScenarioRun(namespace, runId))) {
      final var kafka = new KafkaBootstrapAdmin(context);

      final String operatorToken =
          requireSecretEntry(context.readSecret("quickfix-gateway-operator-secret"), "control_token");
      final String queryOperatorToken =
          requireSecretEntry(context.readSecret("trading-query-operator-secret"), "operator_token");
      final String fixUsername = "T123401";
      final String fixPassword = randomHex(16);
      final String queryToken = randomQueryBearerToken();
      final Map<String, String> baseFixEnv =
          prepareFixClientEnv(context, fixStateDir, fixUsername, fixPassword);

      final Map<String, String> pgSecret = context.readSecret("simplematch-postgres-secrets");
      final Connection pg = context.openPostgresConnection(
          "simplematch", pgSecret.get("postgres_user"), pgSecret.get("postgres_password"));

      final var orderFlow = new FixOrderFlowVerifier(context);
      final var downstream = new MarketDataAndCloseVerifier(context);
      orderFlow.provisionFixAccess(
          operatorToken,
          new FixOrderFlowVerifier.FixAccessSpec(
              "CLIENT-LOCAL",
              "1234",
              List.of(BUYER_ACCOUNT_ID, SELLER_ACCOUNT_ID),
              List.of("FIX.4.4:XTAI->T123401", "FIX.4.4:XTAI->T123402"),
              fixUsername,
              fixPassword),
          Duration.ofSeconds(30));
      downstream.provisionQueryAccess(
          queryOperatorToken,
          new MarketDataAndCloseVerifier.QueryAccessSpec(
              "local-acceptance",
              List.of(BUYER_ACCOUNT_ID, SELLER_ACCOUNT_ID),
              "local-acceptance-1",
              queryToken),
          Duration.ofSeconds(30));
      orderFlow.ensureGatewayOpen(operatorToken, Duration.ofMinutes(2));

      // 1. 透過 account-service gRPC 預置額度與庫存，再執行雙邊買賣成交
      final String tradingDay =
          requireSecretEntry(context.readConfigMap("matching-session-config"), "trading_day");
      orderFlow.provisionAccounts(
          new FixOrderFlowVerifier.AccountProvisionSpec(
              BUYER_ACCOUNT_ID,
              SELLER_ACCOUNT_ID,
              tradingDay,
              ACCOUNT_LIMIT_NOTIONAL_UNITS,
              SYMBOL,
              BOARD_LOT_SHARES),
          Duration.ofSeconds(30));
      final CrossingTradeEvidence trade = orderFlow.verifyCrossingTrade(
          orderConfig(baseFixEnv, "BUY-" + runId, BUYER_ACCOUNT_ID, "1"),
          asSeller(orderConfig(baseFixEnv, "SELL-" + runId, SELLER_ACCOUNT_ID, "2")),
          pg,
          Duration.ofMinutes(2));

      // 2. 送出保持 NEW 的掛單 → 強制驅逐 Matching Pod → 用同一 session 撤單 → 再驗 Gateway 重啟恢復
      final var workloadRecovery = new WorkloadRecoveryVerifier(context);
      try (LiveRestingOrder live = orderFlow.submitRestingOrder(
            orderConfig(baseFixEnv, "REC-" + runId, BUYER_ACCOUNT_ID, "1"),
            pg,
            Duration.ofMinutes(2))) {

        final var cancelledReceipt = new AtomicReference<FixReceipt>();
        final var matchingCluster = new Fabric8MatchingCluster(
            k8s, namespace, (partition, budget) ->
            kafka.committedNextOffset(MATCHING_GROUP, MATCHING_EVENTS_TOPIC, partition,
              budget));
        final var matchingRecovery = new MatchingRecoveryVerifier(
            matchingCluster,
            (clOrdId, budget) -> {
              orderFlow.ensureGatewayOpen(operatorToken, budget);
              final FixReceipt cancelled = live.session().cancel(budget);
              cancelledReceipt.set(cancelled);
              return new CancelReceipt(cancelled.execId());
            },
            (orderId, budget) -> {
              final var settled = FixOrderFlowVerifier.awaitCancelledSettled(
                  pg,
                  new FixOrderFlowVerifier.OrderTarget(orderId, live.settled().clOrdId()),
                  cancelledReceipt.get().execId(),
                  Instant.now().plus(budget));
              return new CancelledOrderView(orderId, settled.lastExecId(), true, true);
            });

        final var restingBeforeCrash = new RestingOrder(
            live.settled().orderId(),
            live.settled().clOrdId(),
            live.settled().sourcePartition(),
            live.settled().sourceOffset(),
            live.settled().sourceOffset() + 1);
        final RecoveryOutcome matchingOutcome = matchingRecovery.verify(
            restingBeforeCrash, new FaultMode.ImmediatePodEviction(), Duration.ofMinutes(3));
        assertInstanceOf(RecoveryOutcome.Verified.class, matchingOutcome);
        assertNotNull(cancelledReceipt.get());

        // 3. Trade Ledger 重啟游標復原
        final var ledgerRestart = workloadRecovery.verifyTradeLedgerRestart(
            pg, new ReplacementMode.GracefulDelete(), Duration.ofMinutes(3));
        assertNotEquals(ledgerRestart.previous().uid(), ledgerRestart.replacement().uid());

        // 4. Gateway 重啟 → 關閉舊轉發並於同一 localPort 重建轉發 → 重新開市 → 驗證 FIX Session 續接
        final int originalLocalFixPort = live.fixPort().getLocalPort();
        final var gatewayRestart = workloadRecovery.replaceGateway(
            new ReplacementMode.GracefulDelete(), Duration.ofMinutes(3));
        assertNotEquals(gatewayRestart.previous().uid(), gatewayRestart.replacement().uid());

        live.fixPort().close();
        try (LocalPortForward _ =
            context.forwardService("quickfix-gateway", 5001, originalLocalFixPort)) {
          orderFlow.ensureGatewayOpen(operatorToken, Duration.ofMinutes(2));
          live.session().recover(cancelledReceipt.get(), Duration.ofMinutes(2));
        }
      }

      // 5. Market Data mTLS gRPC（50053）快照 + 歷史成交/K線 + Trading Query + 收盤驗證 EXPIRED
      final var mdsInstrument = new MarketDataSnapshotObserver.Instrument(VENUE_MIC, SYMBOL);
      final var dayOneQuery = new MarketDataSnapshotObserver.DayQuery(mdsInstrument, tradingDay);
      downstream.verifyMarketDataGrpc(pg, VENUE_MIC, SYMBOL, Duration.ofSeconds(90));
      final long dayOneMdsExecutedAt =
          downstream.verifyMarketDataHistoryAndCandles(
              dayOneQuery, LIMIT_PRICE_UNITS, BOARD_LOT_SHARES, Duration.ofSeconds(60));
      downstream.awaitQueryExecution(trade.buyOrder().orderId(), queryToken,
          Duration.ofSeconds(90));

      try (LiveRestingOrder openBeforeClose = orderFlow.submitRestingOrder(
            orderConfig(baseFixEnv, "CLOSE-" + runId, BUYER_ACCOUNT_ID, "1"),
            pg,
            Duration.ofMinutes(2))) {
        downstream.closeTradingDayAndVerifyExpiration(
            operatorToken, pg, openBeforeClose.settled().orderId(), Duration.ofMinutes(3));
      }

      // 6. Two-Approved-Day Transition (#387 / #376 / #404): Day 1 (2026-08-17) -> Day 2 (2026-08-19)
      final var twoSession = new TwoSessionLifecycleVerifier(context, kafka);
      final LocalDate dayOne = LocalDate.parse(tradingDay);
      final LocalDate dayTwo = LocalDate.of(2026, 8, 19);
      twoSession.recordMarketDataCompletedDayProof(pg, dayOne, Duration.ofMinutes(2));

      final Path repoRoot = Path.of(System.getProperty("verificationRepoRoot"));
      final Path dayTwoParentArtifact =
          repoRoot.resolve("config/market-reference/approved/2026-08-19/market_reference.json");
      twoSession.transitionToNextApprovedDay(
          pg, new DayTransitionSpec(dayOne, dayTwo, dayTwoParentArtifact), Duration.ofMinutes(6));

      // 7. Day 2 fresh state: Account full limit + carried position, Query Day-1 execution retained
      //    with identical committed execution timestamp (#404), MDS empty book + Day-1 close.
      twoSession.verifyDayTwoAccountAndQueryState(
          pg,
          new DayTwoAccountSpec(
              BUYER_ACCOUNT_ID,
              dayTwo,
              BigDecimal.valueOf(ACCOUNT_LIMIT_NOTIONAL_TWD),
              BOARD_LOT_SHARES),
          Duration.ofMinutes(2));
      final long dayOneQueryExecutedAt =
          downstream.awaitQueryExecutionHistory(
              new MarketDataAndCloseVerifier.ExecutionHistoryTarget(
                  BUYER_ACCOUNT_ID, trade.buyOrder().orderId(), tradingDay),
              queryToken,
              Duration.ofSeconds(60));
      if (dayOneQueryExecutedAt != dayOneMdsExecutedAt) {
        throw new IllegalStateException(
            "Cross-service execution timestamp mismatch (#404): Query="
                + dayOneQueryExecutedAt + ", MDS=" + dayOneMdsExecutedAt);
      }
      downstream.verifyPreTradeSnapshot(mdsInstrument, LIMIT_PRICE_UNITS, Duration.ofSeconds(60));
      final long dayOneMdsAfterRotation =
          downstream.verifyMarketDataHistoryAndCandles(
              dayOneQuery, LIMIT_PRICE_UNITS, BOARD_LOT_SHARES, Duration.ofSeconds(60));
      if (dayOneMdsAfterRotation != dayOneMdsExecutedAt) {
        throw new IllegalStateException(
            "MDS Day-1 execution timestamp changed after topic rotation");
      }

      // 8. Explicit manual Day-2 OPEN + Day-2 crossing trade on fresh Day-2 FIX session:
      //    Day-1 seller buys with its eagerly initialized Day-2 limit while Day-1 buyer sells
      //    its carried Day-1 position (zero extra Day-2 account provisioning!).
      orderFlow.ensureGatewayOpen(operatorToken, Duration.ofMinutes(2));
      final Path dayTwoFixDir = Files.createTempDirectory("simplematch-fix-day2-");
      Files.setPosixFilePermissions(dayTwoFixDir, PosixFilePermissions.fromString("rwx------"));
      try {
        final Map<String, String> dayTwoFixEnv =
            prepareFixClientEnv(context, dayTwoFixDir, fixUsername, fixPassword);
        final CrossingTradeEvidence dayTwoTrade =
            orderFlow.verifyCrossingTrade(
                orderConfig(dayTwoFixEnv, "D2-BUY-" + runId, SELLER_ACCOUNT_ID, "1"),
                asSeller(orderConfig(dayTwoFixEnv, "D2-SELL-" + runId, BUYER_ACCOUNT_ID, "2")),
                pg,
                Duration.ofMinutes(2));
        downstream.awaitQueryExecution(
            dayTwoTrade.buyOrder().orderId(), queryToken, Duration.ofSeconds(90));
        downstream.verifyMarketDataGrpc(pg, VENUE_MIC, SYMBOL, Duration.ofSeconds(90));
      } finally {
        deleteRecursively(dayTwoFixDir);
      }
    } finally {
      deleteRecursively(fixStateDir);
    }
  }

  private static Map<String, String> orderConfig(
      Map<String, String> baseEnv,
      String clOrdId,
      UUID accountId,
      String side) {
    final var config = new HashMap<>(baseEnv);
    config.put("SIMPLEMATCH_LIVE_FIX_CL_ORD_ID", clOrdId);
    config.put("SIMPLEMATCH_LIVE_FIX_ACCOUNT_ID", accountId.toString());
    config.put("SIMPLEMATCH_LIVE_FIX_SIDE", side);
    config.put("SIMPLEMATCH_LIVE_FIX_SYMBOL", SYMBOL);
    config.put("SIMPLEMATCH_LIVE_FIX_PRICE", LIMIT_PRICE);
    config.put("SIMPLEMATCH_LIVE_FIX_QUANTITY", Long.toString(BOARD_LOT_SHARES));
    return config;
  }

  /** The Gateway admits one live FIX session per CompID, so the seller logs on as T123402. */
  private static Map<String, String> asSeller(Map<String, String> config) {
    final var seller = new HashMap<>(config);
    seller.put("SIMPLEMATCH_LIVE_FIX_SENDER_COMP_ID", "T123402");
    return seller;
  }

  private static void deleteRecursively(Path root) throws IOException {
    if (!Files.exists(root)) {
      return;
    }
    try (Stream<Path> paths = Files.walk(root)) {
      for (Path p : paths.sorted(Comparator.reverseOrder()).toList()) {
        Files.deleteIfExists(p);
      }
    }
  }

  private static Map<String, String> prepareFixClientEnv(
      KubernetesScenarioContext context,
      Path fixStateDir,
      String fixUsername,
      String fixPassword) throws IOException {
    final Map<String, byte[]> fixSecret = context.readSecretBytes("quickfix-gateway-fix-client-tls");
    final Path keyStore = writePrivateFile(fixStateDir.resolve("client.p12"),
        requireSecretBytes(fixSecret, "client.p12"));
    final Path trustStore = writePrivateFile(fixStateDir.resolve("truststore.p12"),
        requireSecretBytes(fixSecret, "truststore.p12"));
    return Map.of(
        "SIMPLEMATCH_RETAINED_FIX_STATE_DIR", fixStateDir.toString(),
        "SIMPLEMATCH_LIVE_FIX_KEY_STORE", keyStore.toString(),
        "SIMPLEMATCH_LIVE_FIX_KEY_STORE_PASSWORD",
        requireSecretText(fixSecret, "key_store_password"),
        "SIMPLEMATCH_LIVE_FIX_TRUST_STORE", trustStore.toString(),
        "SIMPLEMATCH_LIVE_FIX_TRUST_STORE_PASSWORD",
        requireSecretText(fixSecret, "trust_store_password"),
        "SIMPLEMATCH_LIVE_FIX_USERNAME", fixUsername,
        "SIMPLEMATCH_LIVE_FIX_PASSWORD", fixPassword);
  }

  private static String randomHex(int bytes) {
    final byte[] raw = new byte[bytes];
    new SecureRandom().nextBytes(raw);
    return HexFormat.of().formatHex(raw);
  }

  private static String randomQueryBearerToken() {
    final byte[] raw = new byte[32];
    new SecureRandom().nextBytes(raw);
    return Base64.getUrlEncoder().withoutPadding().encodeToString(raw);
  }

  private static Path writePrivateFile(Path path, byte[] content) throws IOException {
    Files.write(path, content);
    Files.setPosixFilePermissions(path, PosixFilePermissions.fromString("rw-------"));
    return path;
  }

  private static String requireSecretEntry(Map<String, String> secret, String key) {
    final String value = secret.get(key);
    if (value == null || value.isBlank()) {
      throw new IllegalStateException("Required secret key is missing: " + key);
    }
    return value;
  }

  private static byte[] requireSecretBytes(Map<String, byte[]> secret, String key) {
    final byte[] value = secret.get(key);
    if (value == null || value.length == 0) {
      throw new IllegalStateException("Required secret key is missing: " + key);
    }
    return value;
  }

  private static String requireSecretText(Map<String, byte[]> secret, String key) {
    final String value = new String(requireSecretBytes(secret, key), StandardCharsets.UTF_8);
    if (value.isBlank()) {
      throw new IllegalStateException("Required secret key is blank: " + key);
    }
    return value;
  }

  private static String envOrDefault(String key, String fallback) {
    final String value = System.getenv(key);
    return (value == null || value.isBlank()) ? fallback : value;
  }
}
