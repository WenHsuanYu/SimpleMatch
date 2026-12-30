package com.simplematch.tools.kubernetes;

import com.simplematch.proto.v1.account.AccountProvisioningServiceGrpc;
import com.simplematch.proto.v1.account.ProvisionAccountLimitRequest;
import com.simplematch.proto.v1.account.ProvisionAccountPositionRequest;
import com.simplematch.quickfixgateway.fix.PreparedFixSubmission;
import com.simplematch.quickfixgateway.fix.PreparedFixSubmission.FixReceipt;
import com.simplematch.quickfixgateway.fix.PreparedFixSubmission.PreparedSession;
import io.fabric8.kubernetes.client.LocalPortForward;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import tools.jackson.databind.ObjectMapper;

/**
 * 端對端主鏈路驗證：開市、預置雙邊庫存、雙邊買賣成交，以及建立可跨故障復原的 LiveRestingOrder.
 */
public final class FixOrderFlowVerifier {

  private static final String ORDER_SETTLEMENT_SQL =
      """
      SELECT p.status AS order_status,
             p.leaves_quantity_shares,
             r.status AS reservation_status,
             d.exec_id,
             d.source_partition,
             d.source_offset
      FROM persistence.matching_order_projections p
      JOIN account_service.account_reservations r ON r.order_id = p.order_id
      JOIN quickfix_gateway.fix_delivery_intents d
        ON d.recipient_order_id = p.order_id AND d.status = 'SENT'
      WHERE p.order_id = ?::uuid
      ORDER BY d.source_offset DESC
      LIMIT 1
      """;

  private static final String TOTAL_QUARANTINES_SQL =
      """
      SELECT (SELECT count(*) FROM persistence.matching_consumer_quarantines WHERE status = 'QUARANTINED')
           + (SELECT count(*) FROM account_service.matching_event_consumer_quarantines WHERE status = 'QUARANTINED')
           + (SELECT count(*) FROM quickfix_gateway.matching_consumer_quarantines WHERE status = 'QUARANTINED')
      """;

  private static final ObjectMapper JSON = new ObjectMapper();

  private final KubernetesScenarioContext context;

  /** Defines FixOrderFlowVerifier. */
  public FixOrderFlowVerifier(KubernetesScenarioContext context) {
    this.context = Objects.requireNonNull(context, "context is required");
  }

  /** Defines SettledOrder. */
  public record SettledOrder(
      UUID orderId,
      String clOrdId,
      String lastExecId,
      int sourcePartition,
      long sourceOffset) {}

  /** Defines CrossingTradeEvidence. */
  public record CrossingTradeEvidence(SettledOrder buyOrder, SettledOrder sellOrder) {}

  /** Defines LiveRestingOrder. */
  public record LiveRestingOrder(
      SettledOrder settled,
      PreparedSession session,
      LocalPortForward fixPort) implements AutoCloseable {
    @Override
    public void close() throws IOException {
      try {
        session.close();
      } finally {
        fixPort.close();
      }
    }
  }

  /** 呼叫 quickfix-gateway 管理介面開市並確認已進入 OPEN 狀態. */
  public void ensureGatewayOpen(String operatorToken, Duration budget) throws Exception {
    final Instant deadline = Instant.now().plus(budget);
    try (LocalPortForward mgmt = context.forwardService("quickfix-gateway", 8080);
         HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build()) {
      final URI openUri =
          URI.create("http://127.0.0.1:" + mgmt.getLocalPort() + "/operations/open");
      while (Instant.now().isBefore(deadline)) {
        final HttpRequest req = HttpRequest.newBuilder(openUri)
            .timeout(Duration.ofSeconds(10))
            .header("X-SimpleMatch-Operator-Token", operatorToken)
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(
                "{\"actor\":\"k8s-acceptance\",\"reason\":\"open trading day\"}"))
            .build();
        final HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
        if (resp.statusCode() < 400
            && "OPEN".equals(JSON.readTree(resp.body()).path("gateState").asString())) {
          return;
        }
        Thread.sleep(500);
      }
    }
    throw new IllegalStateException("Gateway did not open within " + budget);
  }

  /** Defines FixAccessSpec. */
  public record FixAccessSpec(
      String clientId,
      String brokerCode,
      List<UUID> accountIds,
      List<String> sessionIds,
      String username,
      String password) {}

  /** 透過 quickfix-gateway 管理介面開通 DB-backed FIX Client 與 Counterparty Sessions. */
  public void provisionFixAccess(
      String operatorToken, FixAccessSpec spec, Duration budget) throws Exception {
    try (LocalPortForward mgmt = context.forwardService("quickfix-gateway", 8080);
         HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build()) {
      final String base = "http://127.0.0.1:" + mgmt.getLocalPort() + "/operations";
      final String clientBody =
          JSON.writeValueAsString(
              Map.of(
                  "active",
                  true,
                  "brokerCodes",
                  List.of(spec.brokerCode()),
                  "accountIds",
                  spec.accountIds().stream().map(UUID::toString).toList()));
      final HttpResponse<String> clientResp =
          http.send(
              HttpRequest.newBuilder(URI.create(base + "/fix-clients/" + spec.clientId()))
                  .timeout(budget)
                  .header("X-SimpleMatch-Operator-Token", operatorToken)
                  .header("Content-Type", "application/json")
                  .PUT(HttpRequest.BodyPublishers.ofString(clientBody))
                  .build(),
              HttpResponse.BodyHandlers.ofString());
      if (clientResp.statusCode() != 200) {
        throw new IllegalStateException(
            "Failed to provision FIX client (" + clientResp.statusCode() + "): " + clientResp.body());
      }
      for (String sessionId : spec.sessionIds()) {
        final String peerBody =
            JSON.writeValueAsString(
                Map.of(
                    "sessionId",
                    sessionId,
                    "clientId",
                    spec.clientId(),
                    "username",
                    spec.username(),
                    "password",
                    spec.password(),
                    "enabled",
                    true));
        final HttpResponse<String> peerResp =
            http.send(
                HttpRequest.newBuilder(URI.create(base + "/fix-counterparties"))
                    .timeout(budget)
                    .header("X-SimpleMatch-Operator-Token", operatorToken)
                    .header("Content-Type", "application/json")
                    .PUT(HttpRequest.BodyPublishers.ofString(peerBody))
                    .build(),
                HttpResponse.BodyHandlers.ofString());
        if (peerResp.statusCode() != 200) {
          throw new IllegalStateException(
              "Failed to provision FIX counterparty "
                  + sessionId
                  + " ("
                  + peerResp.statusCode()
                  + "): "
                  + peerResp.body());
        }
      }
    }
  }

  /** Defines AccountProvisionSpec. */
  public record AccountProvisionSpec(
      UUID buyerId,
      UUID sellerId,
      String tradingDay,
      long limitNotionalUnits,
      String symbol,
      long sellerLongQty) {
    public AccountProvisionSpec {
      Objects.requireNonNull(buyerId, "buyerId");
      Objects.requireNonNull(sellerId, "sellerId");
      Objects.requireNonNull(tradingDay, "tradingDay");
      Objects.requireNonNull(symbol, "symbol");
    }
  }

  /** Defines OrderTarget. */
  public record OrderTarget(UUID orderId, String clOrdId) {
    public OrderTarget {
      Objects.requireNonNull(orderId, "orderId");
      Objects.requireNonNull(clOrdId, "clOrdId");
    }
  }

  /** 透過 account-service gRPC 預置買賣雙方當日額度與賣方庫存（經由領域不變量與 outbox）. */
  public void provisionAccounts(AccountProvisionSpec spec, Duration budget) throws Exception {
    Objects.requireNonNull(spec, "spec");
    try (LocalPortForward accountPort = context.forwardService("account-service", 50051)) {
      final ManagedChannel channel = ManagedChannelBuilder
          .forAddress("127.0.0.1", accountPort.getLocalPort())
          .usePlaintext()
          .build();
      try {
        final var stub = AccountProvisioningServiceGrpc.newBlockingStub(channel)
            .withDeadlineAfter(budget.toMillis(), TimeUnit.MILLISECONDS);
        for (UUID accountId : List.of(spec.buyerId(), spec.sellerId())) {
          stub.provisionLimit(ProvisionAccountLimitRequest.newBuilder()
              .setAccountId(accountId.toString())
              .setTradingDay(spec.tradingDay())
              .setLimitTotalNotionalUnits(spec.limitNotionalUnits())
              .build());
        }
        stub.provisionPosition(ProvisionAccountPositionRequest.newBuilder()
            .setAccountId(spec.buyerId().toString())
            .setSymbol(spec.symbol())
            .setLongQuantityShares(0L)
            .build());
        stub.provisionPosition(ProvisionAccountPositionRequest.newBuilder()
            .setAccountId(spec.sellerId().toString())
            .setSymbol(spec.symbol())
            .setLongQuantityShares(spec.sellerLongQty())
            .build());
      } finally {
        channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
      }
    }
  }

  /** 送出雙邊同價買賣單並驗證三方投影皆收斂至 FILLED 且無隔離紀錄. */
  public CrossingTradeEvidence verifyCrossingTrade(
      Map<String, String> buyEnv,
      Map<String, String> sellEnv,
      Connection pg,
      Duration budget) throws Exception {
    final Instant deadline = Instant.now().plus(budget);
    final int timeoutSeconds = Math.max(10, (int) budget.toSeconds());
    try (LocalPortForward fixPort = context.forwardService("quickfix-gateway", 5001);
         PreparedSession buySession =
             new PreparedFixSubmission(withEndpoint(buyEnv, fixPort)).openSession(timeoutSeconds);
         PreparedSession sellSession =
             new PreparedFixSubmission(withEndpoint(sellEnv,
                 fixPort)).openSession(timeoutSeconds)) {
      final FixReceipt buyAck = buySession.submit(timeoutSeconds);
      final FixReceipt sellAck = sellSession.submit(timeoutSeconds);
      final var filled = new ExpectedSettlement("FILLED", "RESERVATION_STATUS_APPLIED", 0L, null);
      final SettledOrder buySettled = awaitOrderSettled(
          pg, new OrderTarget(canonicalOrderId(pg, buyAck.clOrdId()), buyAck.clOrdId()),
          filled, deadline);
      final SettledOrder sellSettled = awaitOrderSettled(
          pg, new OrderTarget(canonicalOrderId(pg, sellAck.clOrdId()), sellAck.clOrdId()),
          filled, deadline);
      return new CrossingTradeEvidence(buySettled, sellSettled);
    }
  }

  /** 送出一筆保持掛單（NEW / RESERVED）的委託，回傳開啟中的 FIX session 與 port-forward 供後續撤單／故障注入. */
  public LiveRestingOrder submitRestingOrder(
      Map<String, String> env, Connection pg, Duration budget) throws Exception {
    final Instant deadline = Instant.now().plus(budget);
    final int timeoutSeconds = Math.max(10, (int) budget.toSeconds());
    final LocalPortForward fixPort = context.forwardService("quickfix-gateway", 5001);
    try {
      final PreparedSession session =
          new PreparedFixSubmission(withEndpoint(env, fixPort)).openSession(timeoutSeconds);
      try {
        final FixReceipt ack = session.submit(timeoutSeconds);
        final SettledOrder settled = awaitOrderSettled(
            pg,
            new OrderTarget(canonicalOrderId(pg, ack.clOrdId()), ack.clOrdId()),
            new ExpectedSettlement("RESTING", "RESERVATION_STATUS_ACCEPTED", null, null),
            deadline);
        return new LiveRestingOrder(settled, session, fixPort);
      } catch (Exception failure) {
        session.close();
        throw failure;
      }
    } catch (Exception failure) {
      fixPort.close();
      throw failure;
    }
  }

  /** 等待已撤單委託在 Trade Ledger、Account 與 Gateway 三方投影皆收斂. */
  public static SettledOrder awaitCancelledSettled(
      Connection pg,
      OrderTarget order,
      String expectedExecId,
      Instant deadline) throws Exception {
    return awaitOrderSettled(
        pg,
        order,
        new ExpectedSettlement("CANCELLED", "RESERVATION_STATUS_RELEASED", null, expectedExecId),
        deadline);
  }

  /** 確認三大消費端皆無任何 QUARANTINED 隔離紀錄. */
  public static void assertZeroQuarantines(Connection pg) {
    final long quarantined =
        jdbc(pg).sql(TOTAL_QUARANTINES_SQL).query(Long.class).single();
    if (quarantined > 0L) {
      throw new IllegalStateException("Expected zero quarantined records, found " + quarantined);
    }
  }

  /** The FIX OrderID is gateway-local; the canonical UUID is durable in the command intent. */
  private static UUID canonicalOrderId(Connection pg, String clOrdId) {
    return jdbc(pg)
        .sql("SELECT canonical_order_id FROM quickfix_gateway.fix_command_intents "
            + "WHERE cl_ord_id = ?")
        .param(clOrdId)
        .query((rs, rowNum) -> rs.getObject(1, UUID.class))
        .optional()
        .orElseThrow(() -> new IllegalStateException("No command intent for ClOrdID " + clOrdId));
  }

  private record ExpectedSettlement(
      String orderState, String reservationState, Long leavesQuantity, String execId) {}

  private static SettledOrder awaitOrderSettled(
      Connection pg,
      OrderTarget order,
      ExpectedSettlement expected,
      Instant deadline) throws Exception {
    final JdbcClient db = jdbc(pg);
    while (Instant.now().isBefore(deadline)) {
      final Optional<SettledOrder> settled =
          db.sql(ORDER_SETTLEMENT_SQL)
              .param(order.orderId().toString())
              .query((rs, rowNum) -> {
                final String orderStatus = rs.getString("order_status");
                final long leaves = rs.getLong("leaves_quantity_shares");
                final String reservationStatus = rs.getString("reservation_status");
                final String execId = rs.getString("exec_id");
                final boolean leavesOk =
                    expected.leavesQuantity() == null || leaves == expected.leavesQuantity();
                final boolean execOk =
                    expected.execId() == null || expected.execId().equals(execId);
                if (expected.orderState().equals(orderStatus)
                    && expected.reservationState().equals(reservationStatus)
                    && leavesOk
                    && execOk) {
                  return new SettledOrder(
                      order.orderId(),
                      order.clOrdId(),
                      execId,
                      rs.getInt("source_partition"),
                      rs.getLong("source_offset"));
                }
                return null;
              })
              .optional()
              .filter(Objects::nonNull);
      if (settled.isPresent()) {
        assertZeroQuarantines(pg);
        return settled.get();
      }
      Thread.sleep(250);
    }
    throw new IllegalStateException(
        "Order " + order.orderId() + " did not converge to " + expected.orderState()
            + "/" + expected.reservationState() + " before deadline");
  }

  private static JdbcClient jdbc(Connection pg) {
    return JdbcClient.create(new SingleConnectionDataSource(pg, true));
  }

  private static Map<String, String> withEndpoint(
      Map<String, String> base, LocalPortForward fixPort) {
    final var merged = new HashMap<>(base);
    merged.put("SIMPLEMATCH_LIVE_FIX_HOST", "127.0.0.1");
    merged.put("SIMPLEMATCH_LIVE_FIX_PORT", Integer.toString(fixPort.getLocalPort()));
    return merged;
  }
}
