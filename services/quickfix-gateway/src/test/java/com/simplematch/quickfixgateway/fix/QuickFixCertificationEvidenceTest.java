package com.simplematch.quickfixgateway.fix;

import static org.assertj.core.api.Assertions.assertThat;

import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.contracts.orders.v2.CancelOrderCommand;
import com.simplematch.contracts.orders.v2.NewOrderCommand;
import com.simplematch.quickfixgateway.config.QuickFixGatewayRuntime;
import com.simplematch.quickfixgateway.risk.RiskSubmissionClient;
import com.simplematch.quickfixgateway.risk.RiskSubmissionResult;
import com.simplematch.quickfixgateway.risk.RiskTestSupport;
import com.simplematch.quickfixgateway.test.FixMessageSnapshot;
import com.simplematch.quickfixgateway.wal.WalAppender;
import com.simplematch.quickfixgateway.wal.WalRecord;
import com.simplematch.quickfixgateway.wal.WalReplayService;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.SocketException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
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
import org.springframework.jdbc.datasource.DriverManagerDataSource;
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
  private static final Clock FIXED_CLOCK = Clock.fixed(FIXED_INSTANT, ZoneOffset.UTC);
  private static final String ACCOUNT_ID = "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c13";

  @TempDir Path tempDir;

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void rejectsMissingOrUntrustedClientCertificateBeforeApplicationAdmission(boolean untrusted)
      throws Exception {
    final int port = reservePort();
    final Path dictionary = workspaceRoot().resolve("config/quickfix/fix-spec/FIX44.xml");
    final Path config = writeAcceptorConfig(port, dictionary);
    final InboundFixMessageHandler handler = Mockito.mock(InboundFixMessageHandler.class);
    final var acceptor =
        new QuickFixAcceptorLifecycle(
            new QuickFixApplicationAdapter(handler),
            new QuickFixGatewayRuntime("test", config, tempDir.resolve("unused.wal")),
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
    final Path walPath = tempDir.resolve("inbound.wal");
    try (WalAppender wal = new WalAppender(walPath, StandardCharsets.UTF_8);
        var executor = Executors.newSingleThreadExecutor()) {
      final var acceptor =
          new QuickFixAcceptorLifecycle(
              secureAdapter(
                  wal,
                  new AcceptingRiskSubmissionClient(),
                  new QuickFixSessionMessageSender(),
                  new OrderSessionRegistry()),
              new QuickFixGatewayRuntime("test", writeAcceptorConfig(port, dictionary), walPath),
              new QuickFixJdbcAcceptorFactory(this::quickFixDataSource));
      final Map<String, String> environment = preparedClientEnvironment(port, completionRequested);
      final var client =
          new PreparedFixSubmission() {
            @Override
            protected String environmentValue(String name) {
              return environment.get(name);
            }
          };
      try {
        acceptor.start();
        final var finished =
            executor.submit(() -> {
              client.runPreparedSubmission();
              return null;
            });
        awaitFile(tempDir.resolve("ready"));
        Files.writeString(tempDir.resolve("release"), "release");
        awaitFile(tempDir.resolve("submit.json"));
        assertThat(Files.readString(tempDir.resolve("submit.json")))
            .contains("\"execType\":\"A\"", "\"ordStatus\":\"A\"");
        if (completionRequested) {
          assertPreparedClientResponds("before-completion");
          Files.writeString(tempDir.resolve("complete"), "FINAL-DELIVERY\n");
          sendPreparedFinalReport("UNRELATED-DELIVERY");
          assertPreparedClientResponds("after-unrelated-delivery");
          assertThat(tempDir.resolve("completed.json")).doesNotExist();
          sendPreparedFinalReport("FINAL-DELIVERY");
        }
        finished.get(15, TimeUnit.SECONDS);
        if (completionRequested) {
          assertThat(Files.readString(tempDir.resolve("completed.json")))
              .contains("\"execId\":\"FINAL-DELIVERY\"", "\"execType\":\"0\"");
        }
      } finally {
        acceptor.stop();
      }
    }
  }

  private Map<String, String> preparedClientEnvironment(int port, boolean completionRequested)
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
                Map.entry(
                    "SIMPLEMATCH_RETAINED_FIX_EVIDENCE", tempDir.resolve("submit.json").toString()),
                Map.entry(
                    "SIMPLEMATCH_RETAINED_FIX_READY_FILE", tempDir.resolve("ready").toString()),
                Map.entry(
                    "SIMPLEMATCH_RETAINED_FIX_RELEASE_FILE", tempDir.resolve("release").toString()),
                Map.entry("SIMPLEMATCH_RETAINED_FIX_TIMEOUT_SECONDS", "15")));
    environment.putAll(FixTestSecurity.clientEnvironment(tempDir));
    if (completionRequested) {
      environment.put(
          "SIMPLEMATCH_RETAINED_FIX_COMPLETION_FILE", tempDir.resolve("complete").toString());
      environment.put(
          "SIMPLEMATCH_RETAINED_FIX_COMPLETION_EVIDENCE",
          tempDir.resolve("completed.json").toString());
    }
    return Map.copyOf(environment);
  }

  private void awaitFile(Path path) throws Exception {
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
    while (!Files.exists(path) && System.nanoTime() < deadline) {
      Thread.sleep(20);
    }
    assertThat(path).exists();
  }

  private void assertPreparedClientResponds(String requestId) throws Exception {
    assertThat(
            Session.sendToTarget(
                new TestRequest(new TestReqID(requestId)),
                new SessionID("FIX.4.4", "SIMPLEMATCH", "CLIENT")))
        .isTrue();
    final Path wireLog = tempDir.resolve("client/log/FIX.4.4-CLIENT-SIMPLEMATCH.messages.log");
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (System.nanoTime() < deadline) {
      if (Files.readString(wireLog)
          .lines()
          .anyMatch(line ->
              line.contains("35=0\u0001") && line.contains("112=" + requestId + "\u0001"))) {
        return;
      }
      Thread.sleep(20);
    }
    throw new AssertionError("prepared client did not answer FIX TestRequest " + requestId);
  }

  private void sendPreparedFinalReport(String execId) throws Exception {
    final var report =
        new ExecutionReport(
            new OrderID("O-PREPARED-ORDER"), new ExecID(execId),
            new ExecType('0'), new OrdStatus('0'),
            new Side('1'), new LeavesQty(10),
            new CumQty(0), new AvgPx(0));
    report.setString(ClOrdID.FIELD, "PREPARED-ORDER");
    assertThat(Session.sendToTarget(report, new SessionID("FIX.4.4", "SIMPLEMATCH", "CLIENT")))
        .isTrue();
  }

  @DisplayName("the QuickFIX simulator verifies the baseline connection and order flow")
  @Test
  void quickFixSimulatorVerifiesSessionLifecycleAndBaselinePath(CapturedOutput output)
      throws Exception {
    final int port = reservePort();
    final Path dictionaryPath = workspaceRoot().resolve("config/quickfix/fix-spec/FIX44.xml");
    assertThat(dictionaryPath).exists();

    final Path acceptorConfigPath = writeAcceptorConfig(port, dictionaryPath);
    final Path initiatorConfigPath = writeInitiatorConfig(port, dictionaryPath);
    final Path walPath = tempDir.resolve("wal").resolve("inbound.wal");

    final WalAppender walAppender = new WalAppender(walPath, StandardCharsets.UTF_8);
    final DriverManagerDataSource quickFixDataSource = quickFixDataSource();
    final QuickFixAcceptorLifecycle acceptorLifecycle =
        new QuickFixAcceptorLifecycle(
            secureAdapter(
                walAppender,
                new AcceptingRiskSubmissionClient(),
                new QuickFixSessionMessageSender(),
                new OrderSessionRegistry()),
            new QuickFixGatewayRuntime("test", acceptorConfigPath, walPath),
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

      final SessionID initiatorSessionId = initiatorApplication.sessionId();
      final NewOrderSingle newOrder = newOrder("C1", "AAPL", "10", "101.25", ACCOUNT_ID);
      assertThat(Session.sendToTarget(newOrder, initiatorSessionId)).isTrue();

      final Message executionReport = initiatorApplication.awaitApplicationMessage();
      assertThat(
              FixMessageSnapshot.snapshot(
                  executionReport, MsgType.FIELD, 37, 17, 150, 39, 54, 151, 14, 6, 11, 55, 60))
          .startsWith("35=8|37=O-C1|17=E-")
          .contains(
              "|150=A|39=A|54=1|151=10|14=0|6=0|11=C1|55=AAPL|" + "60=2024-03-27T08:09:10.123Z");

      final List<WalRecord> walRecords = walAppender.readAll();
      assertThat(walRecords).hasSize(1);
      final WalRecord walRecord = walRecords.getFirst();
      assertThat(walRecord.orderId()).isEqualTo("O-C1");
      assertThat(walRecord.senderCompId()).isEqualTo("CLIENT");
      assertThat(walRecord.targetCompId()).isEqualTo("SIMPLEMATCH");
      assertThat(walRecord.clOrdId()).isEqualTo("C1");
      assertThat(walRecord.accountId()).isEqualTo(ACCOUNT_ID);
      assertThat(walRecord.messageType()).isEqualTo(NewOrderSingle.MSGTYPE);
      assertThat(walRecord.rawFix()).contains("35=D").contains("11=C1");
      assertUuidVersionSeven(walRecord.recordId());
      assertThat(executionReport.getString(17)).isEqualTo("E-" + walRecord.recordId());

      initiator.stop();
      assertThat(initiatorApplication.awaitLogout()).isTrue();
      acceptorLifecycle.stop();

      assertLogContains(
          output, "Gateway created a FIX session. session=FIX.4.4:SIMPLEMATCH->CLIENT");
      assertLogContains(
          output,
          "Gateway authenticated FIX Logon and claimed the session. "
              + "session=FIX.4.4:SIMPLEMATCH->CLIENT");
      assertLogContains(
          output,
          "Gateway received a FIX application message. session=FIX.4.4:SIMPLEMATCH->CLIENT");
      assertLogContains(
          output, "Gateway ended the FIX session. session=FIX.4.4:SIMPLEMATCH->CLIENT");
      assertLogContains(output, "Gateway started the FIX acceptor. env=test");
      assertLogContains(output, "Gateway stopped the FIX acceptor");
    } finally {
      safeStop(initiator);
      acceptorLifecycle.stop();
      walAppender.close();
    }
  }

  @DisplayName("the QuickFIX simulator returns a rejected risk submission")
  @Test
  void quickFixSimulatorPersistsRejectedRiskSubmissionAndReturnsFixReject() throws Exception {
    final int port = reservePort();
    final Path dictionaryPath = workspaceRoot().resolve("config/quickfix/fix-spec/FIX44.xml");
    final Path acceptorConfigPath = writeAcceptorConfig(port, dictionaryPath);
    final Path initiatorConfigPath = writeInitiatorConfig(port, dictionaryPath);
    final Path walPath = tempDir.resolve("wal").resolve("inbound.wal");
    final WalAppender walAppender = new WalAppender(walPath, StandardCharsets.UTF_8);
    final DriverManagerDataSource quickFixDataSource = quickFixDataSource();
    final QuickFixAcceptorLifecycle acceptorLifecycle =
        new QuickFixAcceptorLifecycle(
            secureAdapter(
                walAppender,
                new RejectingRiskSubmissionClient(),
                new QuickFixSessionMessageSender(),
                new OrderSessionRegistry()),
            new QuickFixGatewayRuntime("test", acceptorConfigPath, walPath),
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
                  newOrder("C1", "AAPL", "10", "101.25", ACCOUNT_ID),
                  initiatorApplication.sessionId()))
          .isTrue();

      final Message executionReport = initiatorApplication.awaitApplicationMessage();
      assertThat(
              FixMessageSnapshot.snapshot(executionReport, MsgType.FIELD, 37, 150, 39, 11, 55, 58))
          .isEqualTo(
              "35=8|37=O-C1|150=8|39=8|11=C1|55=AAPL|"
                  + "58=INSUFFICIENT_BUYING_POWER: available cash is insufficient");
      assertThat(walAppender.readAll())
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
    final Path walPath = tempDir.resolve("certification").resolve("inbound.wal");
    final IdempotentRiskSubmissionClient risk = new IdempotentRiskSubmissionClient();
    final RecordingFixSessionMessageSender sender = new RecordingFixSessionMessageSender();
    final OrderSessionRegistry registry = new OrderSessionRegistry();
    final SessionID sessionId = new SessionID("FIX.4.4", "SIMPLEMATCH", "CLIENT1");

    try (WalAppender walAppender = new WalAppender(walPath, StandardCharsets.UTF_8)) {
      final QuickFixApplicationAdapter adapter = secureAdapter(walAppender, risk, sender, registry);
      adapter.fromAdmin(FixTestSecurity.logon(), sessionId);
      adapter.onLogon(sessionId);
      adapter.fromApp(newOrder("C1", "AAPL", "10", "101.25", ACCOUNT_ID), sessionId);
      adapter.fromApp(newOrder("C1", "AAPL", "10", "101.25", ACCOUNT_ID), sessionId);
      adapter.fromApp(newCancelRequest("C1", "CXL-1", ACCOUNT_ID), sessionId);

      assertThat(risk.newDecisionCount()).isEqualTo(1);
      assertThat(risk.cancelDecisionCount()).isEqualTo(1);
      assertThat(walAppender.readAll()).hasSize(2);
      assertThat(sender.messages()).hasSize(1);

      final WalReplayService replayService =
          new WalReplayService(walAppender, RiskTestSupport.submitter(risk));
      assertThat(replayService.replayAll()).isEqualTo(2);
      assertThat(risk.newDecisionCount()).isEqualTo(1);
      assertThat(risk.cancelDecisionCount()).isEqualTo(1);
    }
  }

  private OrderCancelRequest newCancelRequest(
      String originalClientOrderId, String cancelClientOrderId, String account) {
    final OrderCancelRequest cancel = new OrderCancelRequest();
    cancel.setString(OrigClOrdID.FIELD, originalClientOrderId);
    cancel.setString(ClOrdID.FIELD, cancelClientOrderId);
    cancel.setString(Account.FIELD, account);
    cancel.setString(TransactTime.FIELD, "20240327-08:09:10.123");
    return cancel;
  }

  private QuickFixApplicationAdapter secureAdapter(
      WalAppender wal,
      RiskSubmissionClient risk,
      FixSessionMessageSender sender,
      OrderSessionRegistry registry) {
    final InboundFixMessageHandler handler =
        QuickFixIngressTestFixture.compose(
            wal, risk, sender, registry, new FixMessageMapper(), FIXED_CLOCK);
    return new QuickFixApplicationAdapter(
        handler,
        new FixSessionOwnership(),
        "certification",
        FixTestSecurity.access(ACCOUNT_ID, registry));
  }

  private Path writeAcceptorConfig(int port, Path dictionaryPath) throws Exception {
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
            + "ResetOnLogon=Y\n"
            + "ResetOnLogout=Y\n"
            + "ResetOnDisconnect=Y\n"
            + "FileStorePath="
            + tempDir.resolve("acceptor-store")
            + "\n"
            + "FileLogPath="
            + tempDir.resolve("acceptor-log")
            + "\n"
            + FixTestSecurity.acceptorSettings(tempDir)
            + "[SESSION]\n"
            + "SenderCompID=SIMPLEMATCH\n"
            + "TargetCompID=CLIENT\n");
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
            + "SenderCompID=CLIENT\n"
            + "TargetCompID=SIMPLEMATCH\n");
    final SessionSettings settings = new SessionSettings(configPath.toString());
    FixInitiatorSecurity.configure(settings, FixTestSecurity.clientEnvironment(tempDir)::get);
    try (var output = Files.newOutputStream(configPath)) {
      settings.toStream(output);
    }
    return configPath;
  }

  private NewOrderSingle newOrder(
      String clientOrderId, String symbol, String quantity, String price, String account) {
    final NewOrderSingle order = new NewOrderSingle();
    order.setString(ClOrdID.FIELD, clientOrderId);
    order.setString(Symbol.FIELD, symbol);
    order.setChar(Side.FIELD, '1');
    order.setString(OrderQty.FIELD, quantity);
    order.setChar(OrdType.FIELD, '2');
    order.setString(Price.FIELD, price);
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
    return dataSource;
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

  private void assertLogContains(CapturedOutput output, String expected)
      throws InterruptedException {
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (System.nanoTime() < deadline) {
      if (output.getOut().contains(expected) || output.getErr().contains(expected)) {
        return;
      }
      Thread.sleep(50);
    }
    assertThat(output.getOut() + output.getErr()).contains(expected);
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
    public RiskSubmissionResult submitNewOrder(NewOrderCommand command) {
      final String key =
          "NEW:"
              + command.getSenderCompId()
              + ":"
              + command.getTargetCompId()
              + ":"
              + command.getClOrdId();
      final RiskSubmissionResult existing = outcomes.get(key);
      if (existing != null) {
        return existing;
      }
      newDecisions += 1;
      final RiskSubmissionResult result =
          new RiskSubmissionResult(command.getOrderId(), true, "", "");
      outcomes.put(key, result);
      return result;
    }

    @Override
    public RiskSubmissionResult submitCancel(CancelOrderCommand command) {
      final String key =
          "CANCEL:"
              + command.getSenderCompId()
              + ":"
              + command.getTargetCompId()
              + ":"
              + command.getClOrdId();
      final RiskSubmissionResult existing = outcomes.get(key);
      if (existing != null) {
        return existing;
      }
      cancelDecisions += 1;
      final RiskSubmissionResult result =
          new RiskSubmissionResult(command.getOrderId(), true, "", "");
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
    public RiskSubmissionResult submitNewOrder(NewOrderCommand command) {
      return new RiskSubmissionResult(command.getOrderId(), true, "", "");
    }

    @Override
    public RiskSubmissionResult submitCancel(CancelOrderCommand command) {
      return new RiskSubmissionResult(command.getOrderId(), true, "", "");
    }
  }

  private static final class RejectingRiskSubmissionClient implements RiskSubmissionClient {
    @Override
    public RiskSubmissionResult submitNewOrder(NewOrderCommand command) {
      return new RiskSubmissionResult(
          command.getOrderId(),
          false,
          "INSUFFICIENT_BUYING_POWER",
          "available cash is insufficient");
    }

    @Override
    public RiskSubmissionResult submitCancel(CancelOrderCommand command) {
      return new RiskSubmissionResult(command.getOrderId(), true, "", "");
    }
  }

  private static final class TestInitiatorApplication implements Application {
    private final CountDownLatch logonLatch = new CountDownLatch(1);
    private final CountDownLatch logoutLatch = new CountDownLatch(1);
    private final CountDownLatch appMessageLatch = new CountDownLatch(1);
    private final AtomicReference<SessionID> sessionId = new AtomicReference<>();
    private final AtomicReference<Message> applicationMessage = new AtomicReference<>();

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
        throws FieldNotFound, IncorrectDataFormat, IncorrectTagValue, RejectLogon {}

    @Override
    public void fromApp(Message message, SessionID sessionId)
        throws FieldNotFound, IncorrectDataFormat, IncorrectTagValue, UnsupportedMessageType {
      applicationMessage.set(message);
      appMessageLatch.countDown();
    }

    boolean awaitLogon() throws InterruptedException {
      return logonLatch.await(10, TimeUnit.SECONDS);
    }

    boolean awaitLogout() throws InterruptedException {
      return logoutLatch.await(10, TimeUnit.SECONDS);
    }

    Message awaitApplicationMessage() throws InterruptedException {
      assertThat(appMessageLatch.await(10, TimeUnit.SECONDS)).isTrue();
      return applicationMessage.get();
    }

    SessionID sessionId() {
      return sessionId.get();
    }
  }
}
