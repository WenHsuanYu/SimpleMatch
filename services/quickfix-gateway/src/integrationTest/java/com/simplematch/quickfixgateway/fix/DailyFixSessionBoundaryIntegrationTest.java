package com.simplematch.quickfixgateway.fix;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.contracts.v2.VenueMic;
import com.simplematch.quickfixgateway.config.GatewayRuntime;
import com.simplematch.quickfixgateway.domain.OrderSide;
import com.simplematch.quickfixgateway.domain.OrderType;
import com.simplematch.quickfixgateway.domain.TimeInForce;
import com.simplematch.quickfixgateway.risk.RiskSubmissionClient;
import com.simplematch.quickfixgateway.risk.RiskSubmissionResult;
import com.simplematch.quickfixgateway.wal.DurableIntentStore;
import com.simplematch.quickfixgateway.wal.FixCommandIntent;
import com.simplematch.quickfixgateway.wal.FixSessionIdentity;
import com.simplematch.quickfixgateway.wal.WalCommand;
import com.simplematch.quickfixgateway.wal.WalOrderReference;
import com.simplematch.quickfixgateway.wal.WalOrderTerms;
import com.simplematch.quickfixgateway.wal.WalRecord;
import com.simplematch.quickfixgateway.wal.WalRecoveryState;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;
import quickfix.Application;
import quickfix.DefaultMessageFactory;
import quickfix.FieldNotFound;
import quickfix.FileLogFactory;
import quickfix.FileStoreFactory;
import quickfix.Message;
import quickfix.Session;
import quickfix.SessionID;
import quickfix.SessionSettings;
import quickfix.SocketInitiator;
import quickfix.field.Account;
import quickfix.field.ClOrdID;
import quickfix.field.ExecID;
import quickfix.field.ExecType;
import quickfix.field.HandlInst;
import quickfix.field.MsgSeqNum;
import quickfix.field.MsgType;
import quickfix.field.OrdStatus;
import quickfix.field.OrdType;
import quickfix.field.OrderQty;
import quickfix.field.OrigClOrdID;
import quickfix.field.OrigSendingTime;
import quickfix.field.PossDupFlag;
import quickfix.field.PossResend;
import quickfix.field.Price;
import quickfix.field.SenderSubID;
import quickfix.field.Side;
import quickfix.field.Symbol;
import quickfix.field.Text;
import quickfix.field.TransactTime;
import quickfix.fix44.NewOrderSingle;
import quickfix.fix44.OrderCancelRequest;

/**
 * Verifies #384 daily FIX protocol scoping, same-day restart continuity, unresolved prior-day
 * refusal, fresh next-day session initialization, and stale resend/cancel rejection on real
 * QuickFIX/J mTLS and PostgreSQL 18.4.
 */
class DailyFixSessionBoundaryIntegrationTest {
  private static final LocalDate DAY_ONE = LocalDate.of(2026, 8, 17);
  private static final LocalDate DAY_TWO = LocalDate.of(2026, 8, 18);
  private static final Instant DAY_ONE_START = Instant.parse("2026-08-17T01:00:00Z");
  private static final Instant DAY_ONE_ORDER_TIME = Instant.parse("2026-08-17T01:05:00Z");
  private static final Instant DAY_TWO_START = Instant.parse("2026-08-18T01:00:00Z");
  private static final String ACCOUNT_ID = "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c13";
  private static final SessionID ACCEPTOR_SESSION = new SessionID("FIX.4.4", "XTAI", "T123401");
  private static final SessionID INITIATOR_SESSION = new SessionID("FIX.4.4", "T123401", "XTAI");

  @TempDir Path tempDir;

  @DisplayName("same-day restart preserves FIX continuity while next approved day resets cleanly")
  @Test
  void preservesSameDayContinuityAndIsolatesNextApprovedTradingDay() throws Exception {
    final DriverManagerDataSource runtimeDataSource = migratedRuntimeDataSource();
    final JdbcTemplate jdbc = new JdbcTemplate(runtimeDataSource);
    final TransactionTemplate tx =
        new TransactionTemplate(new DataSourceTransactionManager(runtimeDataSource));
    final Path dictionary = workspaceRoot().resolve("config/quickfix/fix-spec/FIX44.xml");
    final RecordingRiskClient risk = new RecordingRiskClient();

    final String dayOneExecId;
    final int dayOneOutgoingSeqAfterOrder;
    final Path dayOneInitiatorStore = tempDir.resolve("initiator-day1-store");

    // --- Day 1: PRE_OPEN rejects, explicit manual OPEN admits, same-day restart preserves ---
    try (DurableIntentStore dayOneWal = openStore(jdbc, tx, DAY_ONE)) {
      final var dayOneBoundary =
          new DailyFixSessionBoundary(jdbc, tx, DAY_ONE, Clock.fixed(DAY_ONE_START, ZoneOffset.UTC));
      assertThatThrownBy(
              () ->
                  dayOneBoundary.isStalePriorSessionResend(
                      newOrder("UNINIT", "20260817-01:00:00.000")))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("has not been prepared");
      final AdmissionGate dayOneGate = new AdmissionGate();
      final int port = reservePort();
      final Path acceptorCfg = writeAcceptorConfig(port, dictionary, "day1-acceptor.cfg");
      final QuickFixAcceptorLifecycle acceptor =
          new AcceptorHarness(runtimeDataSource, risk)
              .acceptor(acceptorCfg, dayOneBoundary, dayOneWal, dayOneGate);
      final Path initiatorCfg =
          writeInitiatorConfig(port, dictionary, "day1-init.cfg", dayOneInitiatorStore);
      final CapturingInitiator initiatorApp = new CapturingInitiator();
      final SocketInitiator initiator = initiator(initiatorApp, initiatorCfg);

      try {
        acceptor.start();
        assertThat(dayOneBoundary.sessionInitializedAt()).contains(DAY_ONE_START);
        initiator.start();
        assertThat(initiatorApp.awaitLogon()).isTrue();

        // Explicit manual admission required: PRE_OPEN rejects without claiming WAL or Risk.
        assertThat(
                Session.sendToTarget(
                    newOrder("PRE-1", "20260817-01:02:00.000"), INITIATOR_SESSION))
            .isTrue();
        final Message preOpenReject = initiatorApp.awaitAppMessage();
        assertThat(preOpenReject.getChar(ExecType.FIELD)).isEqualTo('8');
        assertThat(preOpenReject.getChar(OrdStatus.FIELD)).isEqualTo('8');
        assertThat(risk.submittedOrderIds()).isEmpty();
        assertThat(QuickFixIngressTestFixture.records(dayOneWal)).isEmpty();

        // Explicit manual OPEN admits Day-1 order.
        dayOneGate.open();
        assertThat(
                Session.sendToTarget(newOrder("C1", "20260817-01:05:00.000"), INITIATOR_SESSION))
            .isTrue();
        final Message accepted = initiatorApp.awaitAppMessage();
        assertThat(accepted.getChar(ExecType.FIELD)).isEqualTo('A');
        dayOneExecId = accepted.getString(ExecID.FIELD);
        assertThat(dayOneExecId).startsWith("E-");
        assertThat(risk.submittedOrderIds()).hasSize(1);

        initiator.stop();
        assertThat(initiatorApp.awaitLogout()).isTrue();
        acceptor.stop();

        dayOneOutgoingSeqAfterOrder =
            jdbc.queryForObject(
                "SELECT outgoing_seqnum FROM quickfix_gateway.sessions", Integer.class);
        final int dayOneMessageCount =
            jdbc.queryForObject(
                "SELECT COUNT(*) FROM quickfix_gateway.messages", Integer.class);
        assertThat(dayOneOutgoingSeqAfterOrder).isGreaterThan(2);
        assertThat(dayOneMessageCount).isGreaterThan(0);

        // Same-day restart preserves native QuickFIX/J sessions & messages and stable ExecID.
        final var restartedBoundary =
            new DailyFixSessionBoundary(
                jdbc, tx, DAY_ONE,
                Clock.fixed(DAY_ONE_ORDER_TIME.plusSeconds(60), ZoneOffset.UTC));
        final var epoch = restartedBoundary.prepareForTradingDay();
        assertThat(epoch.transition()).isEqualTo(DailyFixSessionBoundary.Transition.PRESERVED);
        assertThat(epoch.initializedAt()).isEqualTo(DAY_ONE_START);
        assertThat(
                jdbc.queryForObject(
                    "SELECT outgoing_seqnum FROM quickfix_gateway.sessions", Integer.class))
            .isEqualTo(dayOneOutgoingSeqAfterOrder);
        assertThat(
                jdbc.queryForObject(
                    "SELECT COUNT(*) FROM quickfix_gateway.messages", Integer.class))
            .isEqualTo(dayOneMessageCount);

        final AdmissionGate restartedGate = new AdmissionGate();
        restartedGate.open();
        final QuickFixAcceptorLifecycle restartedAcceptor =
            new AcceptorHarness(runtimeDataSource, risk)
                .acceptor(acceptorCfg, restartedBoundary, dayOneWal, restartedGate);
        final CapturingInitiator reconnectedApp = new CapturingInitiator();
        reconnectedApp.injectPossDup("C1", DAY_ONE_ORDER_TIME);
        final SocketInitiator reconnected = initiator(reconnectedApp, initiatorCfg);
        try {
          restartedAcceptor.start();
          reconnected.start();
          assertThat(reconnectedApp.awaitLogon()).isTrue();

          // Same-day duplicate resend with PossDupFlag=Y is accepted idempotently (no stale reject
          // and no second Risk submission), followed by a new same-day order C2 whose sequence
          // continues seamlessly from the preserved Day-1 QuickFIX/J session store.
          final NewOrderSingle sameDayResend = newOrder("C1", "20260817-01:05:00.000");
          assertThat(Session.sendToTarget(sameDayResend, INITIATOR_SESSION)).isTrue();
          assertThat(
                  Session.sendToTarget(
                      newOrder("C2", "20260817-01:06:00.000"), INITIATOR_SESSION))
              .isTrue();
          final Message c2Ack = reconnectedApp.awaitAppMessage();
          assertThat(c2Ack.getString(ClOrdID.FIELD)).isEqualTo("C2");
          assertThat(c2Ack.getChar(ExecType.FIELD)).isEqualTo('A');
          assertThat(c2Ack.getHeader().getInt(MsgSeqNum.FIELD))
              .isGreaterThan(dayOneOutgoingSeqAfterOrder);
          assertThat(risk.submittedOrderIds()).hasSize(2);
        } finally {
          reconnected.stop();
          restartedAcceptor.stop();
        }
      } finally {
        initiator.stop();
        acceptor.stop();
      }

      // Unresolved Day-1 intent blocks Day-2 protocol session rotation without deleting evidence.
      final var unresolvedClaim =
          dayOneWal.claim(
              new FixCommandIntent(
                  new FixSessionIdentity("T123401", "XTAI", ACCEPTOR_SESSION.toString()),
                  new WalOrderReference("O-U1", "U1", "", ACCOUNT_ID, "1234"),
                  new WalCommand.NewOrder(
                      new WalOrderTerms(
                          "AAPL",
                          OrderSide.BUY,
                          "10",
                          "101.25",
                          OrderType.LIMIT,
                          TimeInForce.ROD))),
              DAY_ONE_ORDER_TIME.plusSeconds(120));
      final var blockedDayTwo =
          new DailyFixSessionBoundary(
              jdbc, tx, DAY_TWO, Clock.fixed(DAY_TWO_START, ZoneOffset.UTC));
      assertThatThrownBy(blockedDayTwo::prepareForTradingDay)
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("unresolved durable FIX intents");
      assertThat(
              jdbc.queryForObject(
                  "SELECT outgoing_seqnum FROM quickfix_gateway.sessions", Integer.class))
          .isGreaterThanOrEqualTo(dayOneOutgoingSeqAfterOrder);

      // Resolve Day-1 intent cleanly so Day 2 is authorized; verify durable close marker
      // survives same-day restart and clears upon Day-2 rotation, while quarantine blocks rotation.
      dayOneWal.recordOutcome(
          unresolvedClaim.entry().record().recordId(),
          WalRecoveryState.REJECTED,
          "MARKET_CLOSED",
          "closed before admission");
      dayOneBoundary.recordCloseRequested(DAY_ONE_ORDER_TIME.plusSeconds(300));
      assertThat(dayOneBoundary.isCloseRequested()).isTrue();
      assertThat(
              new DailyFixSessionBoundary(
                      jdbc, tx, DAY_ONE, Clock.fixed(DAY_ONE_ORDER_TIME, ZoneOffset.UTC))
                  .prepareForTradingDay()
                  .closeRequested())
          .isTrue();

      jdbc.update(
          """
          INSERT INTO quickfix_gateway.matching_consumer_quarantines
            (consumer_name, topic, partition_id, offset_value, payload_sha256, reason,
             status, quarantined_at_unix_ms)
          VALUES ('quickfix-gateway-0', 'matching.events', 0, 0, decode(repeat('aa', 32), 'hex'),
            'corrupt', 'QUARANTINED', 100)
          """);
      assertThatThrownBy(blockedDayTwo::prepareForTradingDay)
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("quarantine");
      jdbc.update(
          """
          UPDATE quickfix_gateway.matching_consumer_quarantines
          SET status = 'RECOVERED', recovered_at_unix_ms = 200
          """);
    }

    // --- Day 2: fresh FIX session, stale resend/cancel rejected, Day-2 order works ---
    try (DurableIntentStore dayTwoWal = openStore(jdbc, tx, DAY_TWO)) {
      final var dayTwoBoundary =
          new DailyFixSessionBoundary(
              jdbc, tx, DAY_TWO, Clock.fixed(DAY_TWO_START, ZoneOffset.UTC));
      final var rotated = dayTwoBoundary.prepareForTradingDay();
      assertThat(rotated.transition()).isEqualTo(DailyFixSessionBoundary.Transition.ROTATED);
      assertThat(rotated.closeRequested()).isFalse();
      assertThat(dayTwoBoundary.isCloseRequested()).isFalse();
      assertThat(rotated.initializedAt()).isEqualTo(DAY_TWO_START);
      assertThat(
              jdbc.queryForObject(
                  "SELECT COUNT(*) FROM quickfix_gateway.sessions", Integer.class))
          .isZero();
      assertThat(
              jdbc.queryForObject(
                  "SELECT COUNT(*) FROM quickfix_gateway.messages", Integer.class))
          .isZero();
      assertThat(
              jdbc.queryForObject(
                  "SELECT COUNT(*) FROM quickfix_gateway.fix_command_intents WHERE trading_day = ?",
                  Integer.class,
                  DAY_ONE))
          .isEqualTo(3);

      final AdmissionGate dayTwoGate = new AdmissionGate();
      final int dayTwoPort = reservePort();
      final Path dayTwoAcceptorCfg =
          writeAcceptorConfig(dayTwoPort, dictionary, "day2-acceptor.cfg");
      final QuickFixAcceptorLifecycle dayTwoAcceptor =
          new AcceptorHarness(runtimeDataSource, risk)
              .acceptor(dayTwoAcceptorCfg, dayTwoBoundary, dayTwoWal, dayTwoGate);
      final Path dayTwoInitiatorCfg =
          writeInitiatorConfig(
              dayTwoPort, dictionary, "day2-init.cfg", tempDir.resolve("initiator-day2-store"));
      final CapturingInitiator dayTwoInitApp = new CapturingInitiator();
      dayTwoInitApp.injectPossDup("STALE-DUP", DAY_ONE_ORDER_TIME);
      final SocketInitiator dayTwoInitiator = initiator(dayTwoInitApp, dayTwoInitiatorCfg);

      try {
        dayTwoAcceptor.start();
        dayTwoInitiator.start();
        assertThat(dayTwoInitApp.awaitLogon()).isTrue();

        // Day 2 begins in PRE_OPEN until explicit manual OPEN.
        assertThat(
                Session.sendToTarget(
                    newOrder("D2-PRE", "20260818-01:01:00.000"), INITIATOR_SESSION))
            .isTrue();
        assertThat(dayTwoInitApp.awaitAppMessage().getChar(ExecType.FIELD)).isEqualTo('8');
        assertThat(risk.submittedOrderIds()).hasSize(2);

        dayTwoGate.open();

        // 1. Stale prior-day PossDupFlag=Y resend is rejected without hitting WAL or Risk.
        final NewOrderSingle stalePossDup = newOrder("STALE-DUP", "20260817-01:05:00.000");
        assertThat(Session.sendToTarget(stalePossDup, INITIATOR_SESSION)).isTrue();
        final Message staleDupReject = dayTwoInitApp.awaitAppMessage();
        assertThat(staleDupReject.getChar(ExecType.FIELD)).isEqualTo('8');
        assertThat(staleDupReject.getString(Text.FIELD)).contains("STALE_PRIOR_SESSION_RESEND");

        // 2. Stale prior-day PossResend=Y resend is rejected without hitting WAL or Risk.
        final NewOrderSingle stalePossResend = newOrder("STALE-RESEND", "20260817-01:05:00.000");
        stalePossResend.getHeader().setBoolean(PossResend.FIELD, true);
        assertThat(Session.sendToTarget(stalePossResend, INITIATOR_SESSION)).isTrue();
        final Message staleResendReject = dayTwoInitApp.awaitAppMessage();
        assertThat(staleResendReject.getChar(ExecType.FIELD)).isEqualTo('8');
        assertThat(staleResendReject.getString(Text.FIELD)).contains("STALE_PRIOR_SESSION_RESEND");

        // 3. Stale prior-day cancel targeting Day-1 C1 is rejected as UNKNOWN_ORDER.
        assertThat(
                Session.sendToTarget(
                    newCancel("C1", "CXL-STALE", "20260818-01:02:00.000"), INITIATOR_SESSION))
            .isTrue();
        final Message staleCancelReject = dayTwoInitApp.awaitAppMessage();
        assertThat(staleCancelReject.getHeader().getString(MsgType.FIELD)).isEqualTo("9");
        assertThat(staleCancelReject.getString(Text.FIELD)).contains("UNKNOWN_ORDER");
        assertThat(risk.submittedOrderIds()).hasSize(2);
        assertThat(QuickFixIngressTestFixture.records(dayTwoWal)).isEmpty();

        // 4. Fresh Day-2 order reusing ClOrdID=C1 gets an independent UUIDv7 ExecID.
        assertThat(
                Session.sendToTarget(newOrder("C1", "20260818-01:03:00.000"), INITIATOR_SESSION))
            .isTrue();
        final Message dayTwoAccepted = dayTwoInitApp.awaitAppMessage();
        assertThat(dayTwoAccepted.getChar(ExecType.FIELD)).isEqualTo('A');
        final String dayTwoExecId = dayTwoAccepted.getString(ExecID.FIELD);
        assertThat(dayTwoExecId).startsWith("E-").isNotEqualTo(dayOneExecId);
        assertThat(UUID.fromString(dayTwoExecId.substring(2)).version()).isEqualTo(7);
        assertThat(risk.submittedOrderIds()).hasSize(3);
      } finally {
        dayTwoInitiator.stop();
        dayTwoAcceptor.stop();
      }
    }

    // Regressing back to Day 1 after Day 2 initialized fails closed.
    final var staleDayOne =
        new DailyFixSessionBoundary(jdbc, tx, DAY_ONE, Clock.fixed(DAY_TWO_START, ZoneOffset.UTC));
    assertThatThrownBy(staleDayOne::prepareForTradingDay)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Refusing stale FIX trading day");
  }

  private record AcceptorHarness(DataSource dataSource, RiskSubmissionClient risk) {
    private QuickFixAcceptorLifecycle acceptor(
        Path configPath,
        DailyFixSessionBoundary boundary,
        DurableIntentStore wal,
        AdmissionGate gate) {
      final InboundFixMessageHandler handler =
          QuickFixIngressTestFixture.composer(wal, risk, new QuickFixSessionMessageSender())
              .clock(Clock.fixed(DAY_ONE_ORDER_TIME, ZoneOffset.UTC))
              .admissionGate(gate)
              .staleResendDetector(boundary::isStalePriorSessionResend)
              .build();
      final var adapter =
          new QuickFixApplicationAdapter(
              handler,
              new FixSessionOwnership(),
              "quickfix-gateway-0",
              FixTestSecurity.access(Set.of(ACCOUNT_ID), wal));
      return QuickFixAcceptorLifecycle.builder(
              adapter,
              new GatewayRuntime("test", configPath),
              new QuickFixJdbcAcceptorFactory(() -> dataSource))
          .beforeStart(boundary::prepareForTradingDay)
          .build();
    }
  }

  private SocketInitiator initiator(CapturingInitiator app, Path configPath) throws Exception {
    final SessionSettings settings = new SessionSettings(configPath.toString());
    return new SocketInitiator(
        app,
        new FileStoreFactory(settings),
        settings,
        new CredentialRedactingFixLogFactory(new FileLogFactory(settings)),
        new DefaultMessageFactory());
  }

  private Path writeAcceptorConfig(int port, Path dictionary, String name) throws Exception {
    final Path configPath = tempDir.resolve(name);
    Files.writeString(
        configPath,
        "[DEFAULT]\n"
            + "ConnectionType=acceptor\n"
            + "BeginString=FIX.4.4\n"
            + "UseDataDictionary=Y\n"
            + "DataDictionary="
            + dictionary
            + "\n"
            + "HeartBtInt=5\n"
            + "StartTime=00:00:00\n"
            + "EndTime=23:59:59\n"
            + "SocketAcceptPort="
            + port
            + "\n"
            + "SocketReuseAddress=Y\n"
            + "ResetOnLogon=N\n"
            + "ResetOnLogout=N\n"
            + "ResetOnDisconnect=N\n"
            + FixTestSecurity.acceptorSettings(tempDir)
            + "[SESSION]\n"
            + "SenderCompID=XTAI\n"
            + "TargetCompID=T123401\n");
    return configPath;
  }

  private Path writeInitiatorConfig(
      int port, Path dictionary, String name, Path storePath) throws Exception {
    final Path configPath = tempDir.resolve(name);
    Files.writeString(
        configPath,
        "[DEFAULT]\n"
            + "ConnectionType=initiator\n"
            + "BeginString=FIX.4.4\n"
            + "UseDataDictionary=Y\n"
            + "DataDictionary="
            + dictionary
            + "\n"
            + "HeartBtInt=5\n"
            + "StartTime=00:00:00\n"
            + "EndTime=23:59:59\n"
            + "SocketConnectHost=127.0.0.1\n"
            + "SocketConnectPort="
            + port
            + "\n"
            + "ReconnectInterval=1\n"
            + "ResetOnLogon=N\n"
            + "ResetOnLogout=N\n"
            + "ResetOnDisconnect=N\n"
            + "FileStorePath="
            + storePath
            + "\n"
            + "FileLogPath="
            + storePath.resolveSibling(storePath.getFileName() + "-log")
            + "\n"
            + "[SESSION]\n"
            + "SenderCompID=T123401\n"
            + "TargetCompID=XTAI\n");
    final SessionSettings settings = new SessionSettings(configPath.toString());
    FixInitiatorSecurity.configure(settings, FixTestSecurity.clientEnvironment(tempDir)::get);
    try (var output = Files.newOutputStream(configPath)) {
      settings.toStream(output);
    }
    return configPath;
  }

  private NewOrderSingle newOrder(String clOrdId, String transactTime) {
    final NewOrderSingle order = new NewOrderSingle();
    order.getHeader().setString(SenderSubID.FIELD, "1234");
    order.setString(ClOrdID.FIELD, clOrdId);
    order.setString(Symbol.FIELD, "AAPL");
    order.setChar(Side.FIELD, '1');
    order.setString(OrderQty.FIELD, "10");
    order.setChar(OrdType.FIELD, '2');
    order.setString(Price.FIELD, "101.25");
    order.setChar(HandlInst.FIELD, '1');
    order.setString(TransactTime.FIELD, transactTime);
    order.setString(Account.FIELD, ACCOUNT_ID);
    return order;
  }

  private OrderCancelRequest newCancel(String origClOrdId, String clOrdId, String transactTime) {
    final OrderCancelRequest cancel = new OrderCancelRequest();
    cancel.getHeader().setString(SenderSubID.FIELD, "1234");
    cancel.setString(OrigClOrdID.FIELD, origClOrdId);
    cancel.setString(ClOrdID.FIELD, clOrdId);
    cancel.setString(Symbol.FIELD, "AAPL");
    cancel.setChar(Side.FIELD, '1');
    cancel.setString(Account.FIELD, ACCOUNT_ID);
    cancel.setString(TransactTime.FIELD, transactTime);
    return cancel;
  }

  private DriverManagerDataSource migratedRuntimeDataSource() {
    final DriverManagerDataSource owner = PostgresTestDatabase.create("quickfix-gateway");
    Flyway.configure()
        .dataSource(owner)
        .schemas("quickfix_gateway")
        .defaultSchema("quickfix_gateway")
        .locations("classpath:db/migration/quickfix-gateway")
        .load()
        .migrate();
    return PostgresTestDatabase.runtime(owner);
  }

  private DurableIntentStore openStore(
      JdbcTemplate jdbc, TransactionTemplate tx, LocalDate tradingDay) {
    return new DurableIntentStore(jdbc, tx, tradingDay, VenueMic.XTAI);
  }

  private int reservePort() throws IOException {
    try (ServerSocket socket = new ServerSocket(0)) {
      return socket.getLocalPort();
    }
  }

  private Path workspaceRoot() {
    Path current = Path.of("").toAbsolutePath().normalize();
    while (current != null) {
      if (Files.exists(current.resolve("settings.gradle.kts"))
          || Files.exists(current.resolve(".git"))) {
        return current;
      }
      current = current.getParent();
    }
    throw new IllegalStateException("workspace root not found");
  }

  private static final class RecordingRiskClient implements RiskSubmissionClient {
    private final List<String> orderIds = new CopyOnWriteArrayList<>();

    @Override
    public RiskSubmissionResult submitNewOrder(WalRecord command) {
      orderIds.add(command.recordId());
      return new RiskSubmissionResult(
          command.orderId(), RiskSubmissionResult.Outcome.ACCEPTED, "", "");
    }

    @Override
    public RiskSubmissionResult submitCancel(WalRecord command, String targetOrderId) {
      orderIds.add(command.recordId());
      return new RiskSubmissionResult(
          command.orderId(), RiskSubmissionResult.Outcome.ACCEPTED, "", "");
    }

    List<String> submittedOrderIds() {
      return orderIds;
    }
  }

  private static final class CapturingInitiator implements Application {
    private final CountDownLatch logonLatch = new CountDownLatch(1);
    private final CountDownLatch logoutLatch = new CountDownLatch(1);
    private final AtomicReference<SessionID> session = new AtomicReference<>();
    private final BlockingQueue<Message> appMessages = new LinkedBlockingQueue<>();
    private final AtomicReference<String> possDupClOrdId = new AtomicReference<>();
    private final AtomicReference<Instant> possDupOrigTime = new AtomicReference<>();

    void injectPossDup(String clOrdId, Instant origSendingTime) {
      possDupClOrdId.set(clOrdId);
      possDupOrigTime.set(origSendingTime);
    }

    @Override
    public void onCreate(SessionID sessionId) {
      session.compareAndSet(null, sessionId);
    }

    @Override
    public void onLogon(SessionID sessionId) {
      session.set(sessionId);
      logonLatch.countDown();
    }

    @Override
    public void onLogout(SessionID sessionId) {
      logoutLatch.countDown();
    }

    @Override
    public void toAdmin(Message message, SessionID sessionId) {}

    @Override
    public void toApp(Message message, SessionID sessionId) {
      final String targetClOrdId = possDupClOrdId.get();
      if (targetClOrdId != null && message.isSetField(ClOrdID.FIELD)) {
        try {
          if (targetClOrdId.equals(message.getString(ClOrdID.FIELD))) {
            message.getHeader().setBoolean(PossDupFlag.FIELD, true);
            message.getHeader().setUtcTimeStamp(
                OrigSendingTime.FIELD,
                possDupOrigTime.get().atOffset(ZoneOffset.UTC).toLocalDateTime());
          }
        } catch (FieldNotFound ignored) {
          // Non-order messages are sent unmodified.
        }
      }
    }

    @Override
    public void fromAdmin(Message message, SessionID sessionId) {}

    @Override
    public void fromApp(Message message, SessionID sessionId) {
      appMessages.add(message);
    }

    boolean awaitLogon() throws InterruptedException {
      return logonLatch.await(15, TimeUnit.SECONDS);
    }

    boolean awaitLogout() throws InterruptedException {
      return logoutLatch.await(15, TimeUnit.SECONDS);
    }

    Message awaitAppMessage() throws InterruptedException {
      final Message message = appMessages.poll(15, TimeUnit.SECONDS);
      assertThat(message).as("expected FIX application response").isNotNull();
      return message;
    }
  }
}
