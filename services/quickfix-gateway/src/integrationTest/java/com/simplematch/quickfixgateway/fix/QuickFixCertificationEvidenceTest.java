package com.simplematch.quickfixgateway.fix;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.contracts.v2.VenueMic;
import com.simplematch.proto.v1.risk.CancelOrderCommand;
import com.simplematch.proto.v1.risk.NewOrderCommand;
import com.simplematch.proto.v1.risk.OrderAdmissionAccepted;
import com.simplematch.proto.v1.risk.OrderAdmissionResponse;
import com.simplematch.proto.v1.risk.OrderAdmissionServiceGrpc;
import com.simplematch.quickfixgateway.config.GatewayRuntime;
import com.simplematch.quickfixgateway.risk.GrpcRiskSubmissionClient;
import com.simplematch.quickfixgateway.risk.RiskCommandSubmitter;
import com.simplematch.quickfixgateway.risk.RiskReconciliationClient;
import com.simplematch.quickfixgateway.risk.RiskSubmissionClient;
import com.simplematch.quickfixgateway.risk.RiskSubmissionResult;
import com.simplematch.quickfixgateway.test.FixMessageSnapshot;
import com.simplematch.quickfixgateway.wal.DurableIntentReplayService;
import com.simplematch.quickfixgateway.wal.DurableIntentStore;
import com.simplematch.quickfixgateway.wal.WalRecord;
import io.grpc.ManagedChannelBuilder;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.SocketException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.SSLSocket;
import org.assertj.core.api.Assertions;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;
import quickfix.Application;
import quickfix.DefaultMessageFactory;
import quickfix.DoNotSend;
import quickfix.FieldNotFound;
import quickfix.FileLogFactory;
import quickfix.FileStoreFactory;
import quickfix.IncorrectDataFormat;
import quickfix.IncorrectTagValue;
import quickfix.Message;
import quickfix.RejectLogon;
import quickfix.Session;
import quickfix.SessionID;
import quickfix.SessionSettings;
import quickfix.SocketInitiator;
import quickfix.UnsupportedMessageType;
import quickfix.field.Account;
import quickfix.field.AvgPx;
import quickfix.field.ClOrdID;
import quickfix.field.CumQty;
import quickfix.field.ExecID;
import quickfix.field.ExecType;
import quickfix.field.HandlInst;
import quickfix.field.LeavesQty;
import quickfix.field.MsgType;
import quickfix.field.OrdStatus;
import quickfix.field.OrdType;
import quickfix.field.OrderID;
import quickfix.field.OrderQty;
import quickfix.field.OrigClOrdID;
import quickfix.field.Price;
import quickfix.field.Side;
import quickfix.field.Symbol;
import quickfix.field.TestReqID;
import quickfix.field.TransactTime;
import quickfix.fix44.ExecutionReport;
import quickfix.fix44.NewOrderSingle;
import quickfix.fix44.OrderCancelRequest;
import quickfix.fix44.TestRequest;

@ExtendWith(OutputCaptureExtension.class)
class QuickFixCertificationEvidenceTest {
  private static final Logger LOGGER =
      LoggerFactory.getLogger(QuickFixCertificationEvidenceTest.class);
  private static final Instant FIXED_INSTANT = Instant.parse("2024-03-27T08:09:10.123Z");
  private static final LocalDate TRADING_DAY = LocalDate.of(2024, 3, 27);
  private static final Clock FIXED_CLOCK = Clock.fixed(FIXED_INSTANT, ZoneOffset.UTC);
  private static final String ACCOUNT_ID = "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c13";
  private static final String SECOND_ACCOUNT_ID = "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c14";

  @TempDir Path tempDir;

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void rejectsMissingOrUntrustedClientCertificateBeforeApplicationAdmission(boolean untrusted)
      throws Exception {
    final int port = reservePort();
    final Path dictionary = workspaceRoot().resolve("config/quickfix/fix-spec/FIX44.xml");
    final Path config = writeAcceptorConfig(port, dictionary, true);
    final InboundFixMessageHandler handler = Mockito.mock(InboundFixMessageHandler.class);
    final var acceptor =
        new QuickFixAcceptorLifecycle(
            new QuickFixApplicationAdapter(handler, new FixSessionOwnership(), "tls-test",
                new FixSessionAccess(List.of(), List.of(), Mockito.mock(DurableIntentStore.class))),
            new GatewayRuntime("test", config),
            new QuickFixJdbcAcceptorFactory(this::quickFixDataSource));
    final Path clientIdentity =
        untrusted
            ? FixTestSecurity.tlsStore(Files.createDirectory(tempDir.resolve("untrusted-client")))
            : null;
    final var client =
        FixTestSecurity.clientContext(FixTestSecurity.tlsStore(tempDir), clientIdentity);
    try {
      acceptor.start();
      try (var socket = (SSLSocket) client.getSocketFactory().createSocket("127.0.0.1", port)) {
        socket.setSoTimeout(5000);
        socket.setEnabledProtocols(new String[] {"TLSv1.2"});
        // The peer may close during the client's handshake write before its TLS alert is read.
        Assertions.assertThatThrownBy(socket::startHandshake)
            .isInstanceOfAny(SSLHandshakeException.class, SocketException.class);
      }
      Mockito.verifyNoInteractions(handler);
    } finally {
      acceptor.stop();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void preparedClientPreservesReceiptModeAndWaitsForSelectedDelivery(boolean completionRequested)
      throws Exception {
    final int port = reservePort();
    final Path dictionary = workspaceRoot().resolve("config/quickfix/fix-spec/FIX44.xml");
    final var dataSource = quickFixDataSource();
    try (DurableIntentStore wal = openStore(dataSource)) {
      final var acceptor =
          new QuickFixAcceptorLifecycle(
              secureAdapter(
                  wal,
                  new AcceptingRiskSubmissionClient(),
                  new QuickFixSessionMessageSender(),
                  new OrderSessionRegistry()),
              new GatewayRuntime("test", writeAcceptorConfig(port, dictionary, false)),
              new QuickFixJdbcAcceptorFactory(() -> dataSource));
      final Map<String, String> environment = preparedClientEnvironment(port);
      final var client = new PreparedFixSubmission(environment);
      try {
        acceptor.start();
        try (var session = client.openSession(15)) {
          final var receipt = session.submit(15);
          assertThat(receipt.execType()).isEqualTo('A');
          assertThat(receipt.ordStatus()).isEqualTo('A');
          if (completionRequested) {
            assertPreparedClientResponds("before-completion");
            sendPreparedFinalReport("UNRELATED-DELIVERY");
            assertPreparedClientResponds("after-unrelated-delivery");
            sendPreparedFinalReport("FINAL-DELIVERY");
            final var completed = session.awaitDelivery("FINAL-DELIVERY", 15);
            assertThat(completed.execId()).isEqualTo("FINAL-DELIVERY");
            assertThat(completed.execType()).isEqualTo('0');
            acceptor.stop();
            acceptor.start();
            session.recover(completed, Duration.ofSeconds(30));
          }
        }
      } finally {
        acceptor.stop();
      }
    }
  }

  private Map<String, String> preparedClientEnvironment(int port)
      throws Exception {
    final Map<String, String> environment =
        new HashMap<>(
            Map.ofEntries(
                Map.entry("SIMPLEMATCH_LIVE_FIX_HOST", "127.0.0.1"),
                Map.entry("SIMPLEMATCH_LIVE_FIX_PORT", Integer.toString(port)),
                Map.entry("SIMPLEMATCH_LIVE_FIX_ACCOUNT_ID", ACCOUNT_ID),
                Map.entry("SIMPLEMATCH_LIVE_FIX_CL_ORD_ID", "PREPARED-ORDER"),
                Map.entry("SIMPLEMATCH_LIVE_FIX_SYMBOL", "AAPL"),
                Map.entry("SIMPLEMATCH_LIVE_FIX_QUANTITY", "10"),
                Map.entry("SIMPLEMATCH_LIVE_FIX_PRICE", "101.25"),
                Map.entry(
                    "SIMPLEMATCH_RETAINED_FIX_STATE_DIR", tempDir.resolve("client").toString()),
                Map.entry("SIMPLEMATCH_RETAINED_FIX_TIMEOUT_SECONDS", "15")));
    environment.putAll(FixTestSecurity.clientEnvironment(tempDir));
    return Map.copyOf(environment);
  }

  private void assertPreparedClientResponds(String requestId) throws Exception {
    assertThat(
            Session.sendToTarget(
                new TestRequest(new TestReqID(requestId)),
                new SessionID("FIX.4.4", "XTAI", "T123401")))
        .isTrue();
    final Path wireLog = tempDir.resolve("client/log/FIX.4.4-T123401-XTAI.messages.log");
    await("prepared client did not answer FIX TestRequest " + requestId)
        .atMost(java.time.Duration.ofSeconds(5))
        .pollInterval(java.time.Duration.ofMillis(20))
        .until(() -> Files.exists(wireLog)
            && Files.readString(wireLog)
                .lines()
                .anyMatch(line ->
                    line.contains("35=0\u0001") && line.contains("112=" + requestId + "\u0001")));
  }

  private void sendPreparedFinalReport(String execId) throws Exception {
    final var report =
        new ExecutionReport(
            new OrderID("O-PREPARED-ORDER"), new ExecID(execId),
            new ExecType('0'), new OrdStatus('0'),
            new Side('1'), new LeavesQty(10),
            new CumQty(0), new AvgPx(0));
    report.setString(ClOrdID.FIELD, "PREPARED-ORDER");
    assertThat(Session.sendToTarget(report, new SessionID("FIX.4.4", "XTAI", "T123401")))
        .isTrue();
  }

  @DisplayName("the QuickFIX simulator verifies the baseline connection and order flow")
  @Test
  void quickFixSimulatorVerifiesSessionLifecycleAndBaselinePath(CapturedOutput output)
      throws Exception {
    final int port = reservePort();
    final Path dictionaryPath = workspaceRoot().resolve("config/quickfix/fix-spec/FIX44.xml");
    assertThat(dictionaryPath).exists();

    final Path acceptorConfigPath = writeAcceptorConfig(port, dictionaryPath, true);
    final Path initiatorConfigPath = writeInitiatorConfig(port, dictionaryPath);
    Files.writeString(acceptorConfigPath,
        "\n[SESSION]\nSenderCompID=XTAI\nTargetCompID=T123402\n",
        java.nio.file.StandardOpenOption.APPEND);
    Files.writeString(initiatorConfigPath,
        "\n[SESSION]\nSenderCompID=T123402\nTargetCompID=XTAI\n",
        java.nio.file.StandardOpenOption.APPEND);
    final DriverManagerDataSource quickFixDataSource = quickFixDataSource();
    final DurableIntentStore walAppender = openStore(quickFixDataSource);
    final var received = new CopyOnWriteArrayList<NewOrderCommand>();
    final var riskServer = ServerBuilder.forPort(0)
        .addService(new OrderAdmissionServiceGrpc.OrderAdmissionServiceImplBase() {
          @Override
          public void submitNewOrder(NewOrderCommand command,
              StreamObserver<OrderAdmissionResponse> observer) {
            // This is an independent database connection in the actual RPC server.
            assertThat(new JdbcTemplate(quickFixDataSource).queryForObject(
                "SELECT state FROM quickfix_gateway.fix_command_intents WHERE command_id=?",
                String.class, UUID.fromString(command.getCommandId()))).isEqualTo("UNKNOWN");
            received.add(command);
            observer.onNext(OrderAdmissionResponse.newBuilder()
                .setAccepted(OrderAdmissionAccepted.getDefaultInstance()).build());
            observer.onCompleted();
          }
        }).build().start();
    final var channel = ManagedChannelBuilder.forAddress("127.0.0.1", riskServer.getPort())
        .usePlaintext().build();
    final QuickFixAcceptorLifecycle acceptorLifecycle =
        new QuickFixAcceptorLifecycle(
            secureAdapter(
                walAppender,
                new GrpcRiskSubmissionClient(
                    channel, 1_500L, VenueMic.XTAI, TRADING_DAY),
                new QuickFixSessionMessageSender(),
                new OrderSessionRegistry()),
            new GatewayRuntime("test", acceptorConfigPath),
            new QuickFixJdbcAcceptorFactory(() -> quickFixDataSource));
    final TestInitiatorApplication initiatorApplication = new TestInitiatorApplication(2);
    final SocketInitiator initiator =
        new SocketInitiator(
            initiatorApplication,
            new FileStoreFactory(new SessionSettings(initiatorConfigPath.toString())),
            new SessionSettings(initiatorConfigPath.toString()),
            new CredentialRedactingFixLogFactory(
                new FileLogFactory(new SessionSettings(initiatorConfigPath.toString()))),
            new DefaultMessageFactory());

    try {
      acceptorLifecycle.start();
      initiator.start();

      assertThat(initiatorApplication.awaitLogon()).isTrue();

      final SessionID initiatorSessionId = new SessionID("FIX.4.4", "T123401", "XTAI");
      final NewOrderSingle foreign = newOrder("FOREIGN", ACCOUNT_ID);
      foreign.getHeader().setString(50, "9999");
      assertThat(Session.sendToTarget(foreign, initiatorSessionId)).isTrue();
      assertThat(initiatorApplication.awaitReject().getInt(371)).isEqualTo(50);
      final NewOrderSingle foreignAccount =
          newOrder("FOREIGN-ACCOUNT", "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c15");
      assertThat(Session.sendToTarget(foreignAccount, initiatorSessionId)).isTrue();
      assertThat(initiatorApplication.awaitReject().getInt(371)).isEqualTo(Account.FIELD);
      final NewOrderSingle newOrder = newOrder("C1", ACCOUNT_ID);
      newOrder.getHeader().setString(50, "1234");
      assertThat(Session.sendToTarget(newOrder, initiatorSessionId)).isTrue();

      final Message executionReport = initiatorApplication.awaitApplicationMessage();
      assertThat(
              FixMessageSnapshot.snapshot(
                  executionReport, MsgType.FIELD, 37, 17, 150, 39, 54, 151, 14, 6, 11, 55, 60))
          .startsWith("35=8|37=O-C1|17=E-")
          .contains(
              "|150=A|39=A|54=1|151=10|14=0|6=0|11=C1|55=AAPL|" + "60=2024-03-27T08:09:10.123Z");

      final List<WalRecord> walRecords = QuickFixIngressTestFixture.records(walAppender);
      assertThat(walRecords).hasSize(1);
      final WalRecord walRecord = walRecords.getFirst();
      assertThat(walRecord.orderId()).isEqualTo("O-C1");
      assertThat(walRecord.senderCompId()).isEqualTo("T123401");
      assertThat(walRecord.targetCompId()).isEqualTo("XTAI");
      assertThat(walRecord.clOrdId()).isEqualTo("C1");
      assertThat(walRecord.accountId()).isEqualTo(ACCOUNT_ID);
      assertUuidVersionSeven(walRecord.recordId());
      assertThat(executionReport.getString(17)).isEqualTo("E-" + walRecord.recordId());
      assertThat(walRecord.brokerCode()).isEqualTo("1234");

      final NewOrderSingle secondBranch = newOrder("C2", SECOND_ACCOUNT_ID);
      secondBranch.getHeader().setString(50, "5678");
      assertThat(Session.sendToTarget(secondBranch, initiatorSessionId)).isTrue();
      assertThat(initiatorApplication.awaitApplicationMessage().getString(ClOrdID.FIELD))
          .isEqualTo("C2");
      final SessionID secondSession = new SessionID("FIX.4.4", "T123402", "XTAI");
      final NewOrderSingle secondConnection = newOrder("C3", SECOND_ACCOUNT_ID);
      secondConnection.getHeader().setString(50, "5678");
      assertThat(Session.sendToTarget(secondConnection, secondSession)).isTrue();
      assertThat(initiatorApplication.awaitApplicationMessage().getString(ClOrdID.FIELD))
          .isEqualTo("C3");
      assertThat(QuickFixIngressTestFixture.records(walAppender))
          .extracting(WalRecord::clOrdId, WalRecord::brokerCode, WalRecord::senderCompId,
              WalRecord::accountId)
          .containsExactly(
              Assertions.tuple("C1", "1234", "T123401", ACCOUNT_ID),
              Assertions.tuple("C2", "5678", "T123401", SECOND_ACCOUNT_ID),
              Assertions.tuple("C3", "5678", "T123402", SECOND_ACCOUNT_ID));
      assertThat(received).extracting(NewOrderCommand::getCommandId)
          .containsExactlyElementsOf(
              walAppender.recoveryEntries().stream().map(entry -> entry.record().recordId())
                  .toList());
      assertThat(walAppender.recoveryEntries()).allMatch(entry ->
          entry.state() == com.simplematch.quickfixgateway.wal.WalRecoveryState.ACCEPTED);

      initiator.stop();
      assertThat(initiatorApplication.awaitLogout()).isTrue();
      acceptorLifecycle.stop();

      assertLogContains(
          output, "Gateway created a FIX session. session=FIX.4.4:XTAI->T123401");
      assertLogContains(
          output,
          "Gateway authenticated FIX Logon and claimed the session. "
              + "session=FIX.4.4:XTAI->T123401");
      assertLogContains(
          output,
          "Gateway received a FIX application message. session=FIX.4.4:XTAI->T123401");
      assertLogContains(
          output, "Gateway ended the FIX session. session=FIX.4.4:XTAI->T123401");
      assertLogContains(output, "Gateway started the FIX acceptor. env=test");
      assertLogContains(output, "Gateway stopped the FIX acceptor");
    } finally {
      safeStop(initiator);
      acceptorLifecycle.stop();
      walAppender.close();
      channel.shutdownNow();
      riskServer.shutdownNow();
      assertThat(channel.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
      assertThat(riskServer.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
    }
  }

  @DisplayName("the QuickFIX simulator returns a rejected risk submission")
  @Test
  void quickFixSimulatorPersistsRejectedRiskSubmissionAndReturnsFixReject() throws Exception {
    final int port = reservePort();
    final Path dictionaryPath = workspaceRoot().resolve("config/quickfix/fix-spec/FIX44.xml");
    final Path acceptorConfigPath = writeAcceptorConfig(port, dictionaryPath, true);
    final Path initiatorConfigPath = writeInitiatorConfig(port, dictionaryPath);
    final DriverManagerDataSource quickFixDataSource = quickFixDataSource();
    final DurableIntentStore walAppender = openStore(quickFixDataSource);
    final QuickFixAcceptorLifecycle acceptorLifecycle =
        new QuickFixAcceptorLifecycle(
            secureAdapter(
                walAppender,
                new RejectingRiskSubmissionClient(),
                new QuickFixSessionMessageSender(),
                new OrderSessionRegistry()),
            new GatewayRuntime("test", acceptorConfigPath),
            new QuickFixJdbcAcceptorFactory(() -> quickFixDataSource));
    final TestInitiatorApplication initiatorApplication = new TestInitiatorApplication();
    final SocketInitiator initiator =
        new SocketInitiator(
            initiatorApplication,
            new FileStoreFactory(new SessionSettings(initiatorConfigPath.toString())),
            new SessionSettings(initiatorConfigPath.toString()),
            new CredentialRedactingFixLogFactory(
                new FileLogFactory(new SessionSettings(initiatorConfigPath.toString()))),
            new DefaultMessageFactory());

    try {
      acceptorLifecycle.start();
      initiator.start();
      assertThat(initiatorApplication.awaitLogon()).isTrue();
      assertThat(
              Session.sendToTarget(
                  newOrder("C1", ACCOUNT_ID),
                  initiatorApplication.sessionId()))
          .isTrue();

      final Message executionReport = initiatorApplication.awaitApplicationMessage();
      assertThat(
              FixMessageSnapshot.snapshot(executionReport, MsgType.FIELD, 37, 150, 39, 11, 55, 58))
          .isEqualTo(
              "35=8|37=O-C1|150=8|39=8|11=C1|55=AAPL|"
                  + "58=INSUFFICIENT_BUYING_POWER: available cash is insufficient");
      assertThat(QuickFixIngressTestFixture.records(walAppender))
          .singleElement()
          .satisfies(walRecord -> {
            assertThat(walRecord.orderId()).isEqualTo("O-C1");
            assertThat(walRecord.clOrdId()).isEqualTo("C1");
            assertThat(walRecord.accountId()).isEqualTo(ACCOUNT_ID);
          });
    } finally {
      safeStop(initiator);
      acceptorLifecycle.stop();
      walAppender.close();
    }
  }

  @DisplayName("the public gateway certifies duplicate new, cancel, and WAL recovery")
  @Test
  void publicGatewayCertifiesDuplicateCancelAndRecovery() throws Exception {
    final var dataSource = quickFixDataSource();
    final IdempotentRiskSubmissionClient risk = new IdempotentRiskSubmissionClient();
    final RecordingFixSessionMessageSender sender = new RecordingFixSessionMessageSender();
    final OrderSessionRegistry registry = new OrderSessionRegistry();
    final SessionID sessionId = new SessionID("FIX.4.4", "XTAI", "T123402");

    try (DurableIntentStore walAppender = openStore(dataSource)) {
      final QuickFixApplicationAdapter adapter = secureAdapter(walAppender, risk, sender, registry);
      adapter.fromAdmin(FixTestSecurity.logon(), sessionId);
      adapter.onLogon(sessionId);
      adapter.fromApp(newOrder("C1", ACCOUNT_ID), sessionId);
      adapter.fromApp(newOrder("C1", ACCOUNT_ID), sessionId);
      adapter.fromApp(newCancelRequest("C1", "CXL-1", ACCOUNT_ID), sessionId);
      adapter.fromApp(newCancelRequest("C1", "CXL-1", ACCOUNT_ID), sessionId);

      assertThat(risk.newDecisionCount()).isEqualTo(1);
      assertThat(risk.cancelDecisionCount()).isEqualTo(1);
      assertThat(QuickFixIngressTestFixture.records(walAppender)).hasSize(2);
      assertThat(sender.messages()).hasSize(1);

      final DurableIntentReplayService replayService =
          new DurableIntentReplayService(walAppender,
              new RiskCommandSubmitter(risk),
              Mockito.mock(RiskReconciliationClient.class), new OrderSessionRegistry());
      assertThat(replayService.replayAll()).isEqualTo(2);
      assertThat(risk.newDecisionCount()).isEqualTo(1);
      assertThat(risk.cancelDecisionCount()).isEqualTo(1);
    }
  }

  private OrderCancelRequest newCancelRequest(
      String originalClientOrderId, String cancelClientOrderId, String account) {
    final OrderCancelRequest cancel = new OrderCancelRequest();
    cancel.getHeader().setString(50, "1234");
    cancel.setString(OrigClOrdID.FIELD, originalClientOrderId);
    cancel.setString(ClOrdID.FIELD, cancelClientOrderId);
    cancel.setString(Account.FIELD, account);
    cancel.setString(TransactTime.FIELD, "20240327-08:09:10.123");
    return cancel;
  }

  private QuickFixApplicationAdapter secureAdapter(
      DurableIntentStore wal,
      RiskSubmissionClient risk,
      FixSessionMessageSender sender,
      OrderSessionRegistry registry) {
    final InboundFixMessageHandler handler =
        QuickFixIngressTestFixture.composer(wal, risk, sender)
            .registry(registry)
            .clock(FIXED_CLOCK)
            .build();
    return new QuickFixApplicationAdapter(
        handler,
        new FixSessionOwnership(),
        "certification",
        FixTestSecurity.access(Set.of(ACCOUNT_ID, SECOND_ACCOUNT_ID), wal));
  }

  private Path writeAcceptorConfig(int port, Path dictionaryPath, boolean resetSequence)
      throws Exception {
    final Path configPath = tempDir.resolve("acceptor.cfg");
    Files.writeString(
        configPath,
        "[DEFAULT]\n"
            + "ConnectionType=acceptor\n"
            + "BeginString=FIX.4.4\n"
            + "UseDataDictionary=Y\n"
            + "DataDictionary="
            + dictionaryPath
            + "\n"
            + "HeartBtInt=5\n"
            + "StartTime=00:00:00\n"
            + "EndTime=23:59:59\n"
            + "SocketAcceptPort="
            + port
            + "\n"
            + "SocketReuseAddress=Y\n"
            + "ResetOnLogon=" + (resetSequence ? "Y" : "N") + "\n"
            + "ResetOnLogout=" + (resetSequence ? "Y" : "N") + "\n"
            + "ResetOnDisconnect=" + (resetSequence ? "Y" : "N") + "\n"
            + "FileStorePath="
            + tempDir.resolve("acceptor-store")
            + "\n"
            + "FileLogPath="
            + tempDir.resolve("acceptor-log")
            + "\n"
            + FixTestSecurity.acceptorSettings(tempDir)
            + "[SESSION]\n"
            + "SenderCompID=XTAI\n"
            + "TargetCompID=T123401\n");
    return configPath;
  }

  private Path writeInitiatorConfig(int port, Path dictionaryPath) throws Exception {
    final Path configPath = tempDir.resolve("initiator.cfg");
    Files.writeString(
        configPath,
        "[DEFAULT]\n"
            + "ConnectionType=initiator\n"
            + "BeginString=FIX.4.4\n"
            + "UseDataDictionary=Y\n"
            + "DataDictionary="
            + dictionaryPath
            + "\n"
            + "HeartBtInt=5\n"
            + "StartTime=00:00:00\n"
            + "EndTime=23:59:59\n"
            + "SocketConnectHost=127.0.0.1\n"
            + "SocketConnectPort="
            + port
            + "\n"
            + "ReconnectInterval=1\n"
            + "ResetOnLogon=Y\n"
            + "ResetOnLogout=Y\n"
            + "ResetOnDisconnect=Y\n"
            + "FileStorePath="
            + tempDir.resolve("initiator-store")
            + "\n"
            + "FileLogPath="
            + tempDir.resolve("initiator-log")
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

  private NewOrderSingle newOrder(String clientOrderId, String account) {
    final NewOrderSingle order = new NewOrderSingle();
    order.getHeader().setString(50, "1234");
    order.setString(ClOrdID.FIELD, clientOrderId);
    order.setString(Symbol.FIELD, "AAPL");
    order.setChar(Side.FIELD, '1');
    order.setString(OrderQty.FIELD, "10");
    order.setChar(OrdType.FIELD, '2');
    order.setString(Price.FIELD, "101.25");
    order.setChar(HandlInst.FIELD, '1');
    order.setString(TransactTime.FIELD, "20240327-08:09:10.123");
    order.setString(Account.FIELD, account);
    return order;
  }

  private int reservePort() throws IOException {
    try (ServerSocket serverSocket = new ServerSocket(0)) {
      return serverSocket.getLocalPort();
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

  private DriverManagerDataSource quickFixDataSource() {
    final DriverManagerDataSource dataSource = PostgresTestDatabase.create("quickfix-gateway");
    Flyway.configure()
        .dataSource(dataSource)
        .schemas("quickfix_gateway")
        .defaultSchema("quickfix_gateway")
        .locations("classpath:db/migration/quickfix-gateway")
        .load()
        .migrate();
    return PostgresTestDatabase.runtime(dataSource);
  }

  private DurableIntentStore openStore(DriverManagerDataSource dataSource) {
    return new DurableIntentStore(new JdbcTemplate(dataSource),
        new TransactionTemplate(new DataSourceTransactionManager(dataSource)),
        TRADING_DAY, VenueMic.XTAI);
  }

  private void safeStop(SocketInitiator initiator) {
    if (initiator == null) {
      return;
    }
    try {
      initiator.stop();
    } catch (Exception stopFailure) {
      LOGGER.warn("QuickFIX initiator could not be stopped during test cleanup", stopFailure);
    }
  }

  private void assertLogContains(CapturedOutput output, String expected) {
    await()
        .atMost(java.time.Duration.ofSeconds(5))
        .pollInterval(java.time.Duration.ofMillis(50))
        .untilAsserted(() -> assertThat(output.getOut() + output.getErr()).contains(expected));
  }

  private void assertUuidVersionSeven(String rawUuid) {
    assertThat(UUID.fromString(rawUuid).version()).isEqualTo(7);
  }

  private static final class RecordingFixSessionMessageSender implements FixSessionMessageSender {
    private final List<Message> messages = new ArrayList<>();

    @Override
    public void send(SessionID sessionId, Message message) {
      messages.add(message);
    }

    private List<Message> messages() {
      return messages;
    }
  }

  private static final class IdempotentRiskSubmissionClient implements RiskSubmissionClient {
    private final Map<String, RiskSubmissionResult> outcomes = new HashMap<>();
    private int newDecisions;
    private int cancelDecisions;

    @Override
    public RiskSubmissionResult submitNewOrder(WalRecord command) {
      final String key =
          "NEW:"
              + command.senderCompId()
              + ":"
              + command.targetCompId()
              + ":"
              + command.clOrdId();
      final RiskSubmissionResult existing = outcomes.get(key);
      if (existing != null) {
        return existing;
      }
      newDecisions += 1;
      final RiskSubmissionResult result =
          new RiskSubmissionResult(command.orderId(), RiskSubmissionResult.Outcome.ACCEPTED, "", "");
      outcomes.put(key, result);
      return result;
    }

    @Override
    public RiskSubmissionResult submitCancel(WalRecord command, String targetOrderId) {
      final String key =
          "CANCEL:"
              + command.senderCompId()
              + ":"
              + command.targetCompId()
              + ":"
              + command.clOrdId();
      final RiskSubmissionResult existing = outcomes.get(key);
      if (existing != null) {
        return existing;
      }
      cancelDecisions += 1;
      final RiskSubmissionResult result =
          new RiskSubmissionResult(command.orderId(), RiskSubmissionResult.Outcome.ACCEPTED, "", "");
      outcomes.put(key, result);
      return result;
    }

    private int newDecisionCount() {
      return newDecisions;
    }

    private int cancelDecisionCount() {
      return cancelDecisions;
    }
  }

  private static final class AcceptingRiskSubmissionClient implements RiskSubmissionClient {
    @Override
    public RiskSubmissionResult submitNewOrder(WalRecord command) {
      return new RiskSubmissionResult(command.orderId(), RiskSubmissionResult.Outcome.ACCEPTED, "", "");
    }

    @Override
    public RiskSubmissionResult submitCancel(WalRecord command, String targetOrderId) {
      return new RiskSubmissionResult(command.orderId(), RiskSubmissionResult.Outcome.ACCEPTED, "", "");
    }
  }

  private static final class RejectingRiskSubmissionClient implements RiskSubmissionClient {
    @Override
    public RiskSubmissionResult submitNewOrder(WalRecord command) {
      return new RiskSubmissionResult(
          command.orderId(), RiskSubmissionResult.Outcome.REJECTED,
          "INSUFFICIENT_BUYING_POWER",
          "available cash is insufficient");
    }

    @Override
    public RiskSubmissionResult submitCancel(WalRecord command, String targetOrderId) {
      return new RiskSubmissionResult(command.orderId(), RiskSubmissionResult.Outcome.ACCEPTED, "", "");
    }
  }

  private static final class TestInitiatorApplication implements Application {
    private final CountDownLatch logonLatch;
    private final CountDownLatch logoutLatch = new CountDownLatch(1);
    private final AtomicReference<SessionID> sessionId = new AtomicReference<>();
    private final BlockingQueue<Message> applicationMessages = new LinkedBlockingQueue<>();
    private final BlockingQueue<Message> rejects = new LinkedBlockingQueue<>();

    TestInitiatorApplication() {
      this(1);
    }

    TestInitiatorApplication(int sessions) {
      logonLatch = new CountDownLatch(sessions);
    }

    @Override
    public void onCreate(SessionID sessionId) {
      this.sessionId.compareAndSet(null, sessionId);
    }

    @Override
    public void onLogon(SessionID sessionId) {
      this.sessionId.set(sessionId);
      logonLatch.countDown();
    }

    @Override
    public void onLogout(SessionID sessionId) {
      logoutLatch.countDown();
    }

    @Override
    public void toAdmin(Message message, SessionID sessionId) {}

    @Override
    public void toApp(Message message, SessionID sessionId) throws DoNotSend {}

    @Override
    public void fromAdmin(Message message, SessionID sessionId)
        throws FieldNotFound, IncorrectDataFormat, IncorrectTagValue, RejectLogon {
      if (MsgType.REJECT.equals(message.getHeader().getString(MsgType.FIELD))) {
        rejects.add(message);
      }
    }

    @Override
    public void fromApp(Message message, SessionID sessionId)
        throws FieldNotFound, IncorrectDataFormat, IncorrectTagValue, UnsupportedMessageType {
      applicationMessages.add(message);
    }

    boolean awaitLogon() throws InterruptedException {
      return logonLatch.await(10, TimeUnit.SECONDS);
    }

    boolean awaitLogout() throws InterruptedException {
      return logoutLatch.await(10, TimeUnit.SECONDS);
    }

    Message awaitApplicationMessage() throws InterruptedException {
      final Message message = applicationMessages.poll(10, TimeUnit.SECONDS);
      assertThat(message).isNotNull();
      return message;
    }

    Message awaitReject() throws InterruptedException {
      final Message message = rejects.poll(10, TimeUnit.SECONDS);
      assertThat(message).isNotNull();
      return message;
    }

    SessionID sessionId() {
      return sessionId.get();
    }
  }
}
