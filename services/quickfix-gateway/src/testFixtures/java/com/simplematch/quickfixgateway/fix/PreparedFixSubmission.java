package com.simplematch.quickfixgateway.fix;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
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
import quickfix.field.ClOrdID;
import quickfix.field.ExecID;
import quickfix.field.ExecType;
import quickfix.field.HandlInst;
import quickfix.field.MsgSeqNum;
import quickfix.field.MsgType;
import quickfix.field.OrdStatus;
import quickfix.field.OrdType;
import quickfix.field.OrderID;
import quickfix.field.OrderQty;
import quickfix.field.Price;
import quickfix.field.Side;
import quickfix.field.Symbol;
import quickfix.field.Text;
import quickfix.field.TimeInForce;
import quickfix.field.TransactTime;
import quickfix.fix44.ExecutionReport;
import quickfix.fix44.NewOrderSingle;

/**
 * Prepares one external FIX session and waits for the certification runner to release the order.
 */
public class PreparedFixSubmission {
  private static final DateTimeFormatter FIX_TIMESTAMP =
      DateTimeFormatter.ofPattern("yyyyMMdd-HH:mm:ss.SSS")
          .withLocale(Locale.ROOT)
          .withZone(ZoneOffset.UTC);

  /** One immutable authenticated IOC order for the bounded multi-owner scenario. */
  public record IocOrder(String clOrdId, UUID accountId, String symbol,
      long quantity, long priceUnits) {
    /** Rejects malformed inputs before any authenticated submission. */
    public IocOrder {
      Objects.requireNonNull(accountId);
      if (clOrdId == null || !clOrdId.matches("[A-Za-z0-9-]{1,64}")
          || symbol == null || symbol.isBlank() || quantity <= 0L || priceUnits <= 0L) {
        throw new IllegalArgumentException("Invalid bounded IOC input");
      }
    }
  }

  /** Retains both physical FIX replies for the exact submitted ClOrdID. */
  public record IocReceipt(String clOrdId, String orderId, String acceptedExecId,
      int acceptedSequence, String terminalExecId, int terminalSequence) {}

  /** Monotonic bounds of actual sends and replies, excluding logon and teardown. */
  public record IocBatch(List<IocReceipt> receipts, long firstWaveNanos, long lastReplyNanos) {}

  /**
   * Sends each bounded wave before waiting for any of its replies, using one real TLS session.
   * The caller selects genuine routed orders and independently verifies all durable effects.
   */
  public IocBatch runIocBatch(List<IocOrder> requested, int waveSize,
      CountDownLatch firstWaveSent) throws Exception {
    return runIocBatch(requested, waveSize, firstWaveSent, () -> null);
  }

  /** Requalifies admission between completed waves without splitting the real FIX session. */
  public IocBatch runIocBatch(List<IocOrder> requested, int waveSize,
      CountDownLatch firstWaveSent, Callable<Void> betweenWaves) throws Exception {
    final var orders = List.copyOf(requested);
    Objects.requireNonNull(firstWaveSent);
    Objects.requireNonNull(betweenWaves);
    if (orders.isEmpty() || orders.size() > 1000 || waveSize < 1 || waveSize > 25
        || orders.stream().map(IocOrder::clOrdId).distinct().count() != orders.size()) {
      throw new IllegalArgumentException("IOC batch must have unique IDs and bounded waves");
    }
    final int timeout = integerEnvironment("SIMPLEMATCH_RETAINED_FIX_TIMEOUT_SECONDS",
        "300", 1, 300);
    final var directory = requiredPath("SIMPLEMATCH_RETAINED_FIX_STATE_DIR");
    Files.createDirectories(directory);
    final var settings = new SessionSettings(writeInitiatorConfig(directory,
        requiredEnvironment("SIMPLEMATCH_LIVE_FIX_HOST"), positivePort("SIMPLEMATCH_LIVE_FIX_PORT"),
        environmentOrDefault("SIMPLEMATCH_LIVE_FIX_SENDER_COMP_ID", "CLIENT"),
        environmentOrDefault("SIMPLEMATCH_LIVE_FIX_TARGET_COMP_ID", "SIMPLEMATCH"),
        dictionaryPath()).toString());
    FixInitiatorSecurity.configure(settings, this::environmentValue);
    final var application = new PreparedInitiatorApplication();
    final var observer = new FixWireLogObserver(
        new CredentialRedactingFixLogFactory(new FileLogFactory(settings)));
    final var initiator = new SocketInitiator(application, new FileStoreFactory(settings),
        settings, observer, new DefaultMessageFactory());
    try {
      initiator.start();
      assertThat(application.awaitLogon(timeout)).as("batch FIX logon").isTrue();
      final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeout);
      final var receipts = new ArrayList<IocReceipt>(orders.size());
      long firstWaveNanos = 0;
      for (int start = 0; start < orders.size(); start += waveSize) {
        final var wave = orders.subList(start, Math.min(orders.size(), start + waveSize));
        for (var input : wave) {
          remainingSeconds(deadline);
          final var order = newOrder(input.clOrdId(), input.symbol(),
              Long.toString(input.quantity()), BigDecimal.valueOf(input.priceUnits(), 4)
                  .toPlainString(), input.accountId().toString(), "3");
          order.setChar(Side.FIELD, '1');
          assertThat(Session.sendToTarget(order, application.sessionId())).isTrue();
        }
        if (start == 0) {
          firstWaveNanos = System.nanoTime();
          firstWaveSent.countDown();
        }
        receipts.addAll(application.collectIocWave(wave, deadline));
        if (start + wave.size() < orders.size()) {
          betweenWaves.call();
          remainingSeconds(deadline);
        }
      }
      remainingSeconds(deadline);
      return new IocBatch(List.copyOf(receipts), firstWaveNanos, System.nanoTime());
    } finally {
      initiator.stop(true);
    }
  }

  private static int remainingSeconds(long deadline) throws TimeoutException {
    final long nanos = deadline - System.nanoTime();
    if (nanos <= 0L) {
      throw new TimeoutException("Bounded IOC batch expired");
    }
    return Math.toIntExact(Math.ceilDiv(nanos, TimeUnit.SECONDS.toNanos(1)));
  }

  /** Runs one prepared FIX submission using the configured endpoint and handoff files. */
  public void runPreparedSubmission() throws Exception {
    final String host = requiredEnvironment("SIMPLEMATCH_LIVE_FIX_HOST");
    final int port = positivePort("SIMPLEMATCH_LIVE_FIX_PORT");
    final String senderCompId =
        environmentOrDefault("SIMPLEMATCH_LIVE_FIX_SENDER_COMP_ID", "CLIENT");
    final String targetCompId =
        environmentOrDefault("SIMPLEMATCH_LIVE_FIX_TARGET_COMP_ID", "SIMPLEMATCH");
    final Path stateDir = requiredPath("SIMPLEMATCH_RETAINED_FIX_STATE_DIR");
    final Path evidencePath = requiredPath("SIMPLEMATCH_RETAINED_FIX_EVIDENCE");
    final Path readyFile = requiredPath("SIMPLEMATCH_RETAINED_FIX_READY_FILE");
    final Path releaseFile = requiredPath("SIMPLEMATCH_RETAINED_FIX_RELEASE_FILE");
    final Path dictionary = dictionaryPath();
    final String clOrdId = requiredEnvironment("SIMPLEMATCH_LIVE_FIX_CL_ORD_ID");
    final String accountId =
        canonicalAccountId(requiredEnvironment("SIMPLEMATCH_LIVE_FIX_ACCOUNT_ID"));
    final String side = environmentOrDefault("SIMPLEMATCH_LIVE_FIX_SIDE", "1");
    assertThat(side).as("FIX Side").isIn("1", "2");
    final String symbol = requiredEnvironment("SIMPLEMATCH_LIVE_FIX_SYMBOL");
    final String quantity = requiredEnvironment("SIMPLEMATCH_LIVE_FIX_QUANTITY");
    final String price = requiredEnvironment("SIMPLEMATCH_LIVE_FIX_PRICE");
    final String timeInForce = environmentOrDefault("SIMPLEMATCH_LIVE_FIX_TIME_IN_FORCE", "0");
    assertThat(timeInForce).as("FIX TimeInForce").isIn("0", "3", "4");
    final int timeoutSeconds =
        integerEnvironment("SIMPLEMATCH_RETAINED_FIX_TIMEOUT_SECONDS", "60", 1, 300);

    Files.createDirectories(stateDir);
    Files.createDirectories(Objects.requireNonNull(evidencePath.toAbsolutePath().getParent(),
        "FIX evidence path must name a file"));
    Files.createDirectories(Objects.requireNonNull(readyFile.toAbsolutePath().getParent(),
        "FIX ready path must name a file"));
    Files.deleteIfExists(readyFile);
    Files.deleteIfExists(releaseFile);
    assertThat(dictionary).exists().isRegularFile();

    final SessionSettings settings =
        new SessionSettings(
            writeInitiatorConfig(stateDir, host, port, senderCompId, targetCompId, dictionary)
                .toString());
    FixInitiatorSecurity.configure(settings, this::environmentValue);
    final PreparedInitiatorApplication application = new PreparedInitiatorApplication();
    final FixWireLogObserver wireObserver =
        new FixWireLogObserver(new CredentialRedactingFixLogFactory(new FileLogFactory(settings)));
    final SocketInitiator initiator =
        new SocketInitiator(
            application,
            new FileStoreFactory(settings),
            settings,
            wireObserver,
            new DefaultMessageFactory());

    try {
      initiator.start();
      assertThat(application.awaitLogon(timeoutSeconds)).as("prepared FIX logon").isTrue();
      final SessionID sessionId = application.sessionId();
      assertThat(sessionId).isNotNull();

      Files.writeString(readyFile, "ready\n");
      awaitRelease(releaseFile, timeoutSeconds);

      final long sentAtEpochMs = Instant.now().toEpochMilli();
      final NewOrderSingle order =
          newOrder(clOrdId, symbol, quantity, price, accountId, timeInForce);
      order.setChar(Side.FIELD, side.charAt(0));
      assertThat(Session.sendToTarget(order, sessionId)).isTrue();

      final ExecutionReport report = application.awaitExecutionReport(clOrdId, timeoutSeconds);
      writeEvidence(evidencePath, report, sentAtEpochMs, accountId, timeInForce, null);
      rejectIfRequested(application,
          new FixRecoveryProbe.Exchange(sessionId, order, report), timeoutSeconds);
      completeDeliveryIfRequested(
          application, report, sentAtEpochMs, accountId, timeInForce, timeoutSeconds);
      application.recoveryProbe.completeIfRequested(
          new FixRecoveryProbe.Exchange(sessionId, order, report), wireObserver, timeoutSeconds);
      new FixCancelProbe(this::environmentValue).completeIfRequested(
          new FixRecoveryProbe.Exchange(sessionId, order, report),
          (originalId, remaining) ->
              application.awaitExecutionReport(originalId, remaining, FixCancelProbe::isCancelled),
          timeoutSeconds);
    } finally {
      initiator.stop(true);
    }
  }

  private void rejectIfRequested(PreparedInitiatorApplication application,
      FixRecoveryProbe.Exchange exchange, int timeoutSeconds) throws Exception {
    final String release = environmentValue("SIMPLEMATCH_RETAINED_FIX_REJECT_RELEASE");
    if (release == null || release.isBlank()) {
      return;
    }
    awaitRelease(Path.of(release), timeoutSeconds);
    final var rejected = (NewOrderSingle) exchange.order().clone();
    final String identity = "REJ-" + rejected.getString(ClOrdID.FIELD);
    rejected.setString(ClOrdID.FIELD, identity);
    final long sentAt = System.currentTimeMillis();
    assertThat(Session.sendToTarget(rejected, exchange.sessionId())).isTrue();
    final var report = application.awaitExecutionReport(identity, timeoutSeconds);
    assertThat(report.getChar(ExecType.FIELD)).isEqualTo('8');
    assertThat(report.getChar(OrdStatus.FIELD)).isEqualTo('8');
    writeEvidence(
        requiredPath("SIMPLEMATCH_RETAINED_FIX_REJECT_EVIDENCE"),
        report,
        sentAt,
        rejected.getString(Account.FIELD),
        rejected.getString(TimeInForce.FIELD),
        null);
  }

  private void completeDeliveryIfRequested(
      PreparedInitiatorApplication application,
      ExecutionReport initialReport,
      long sentAtEpochMs,
      String accountId,
      String timeInForce,
      int timeoutSeconds)
      throws Exception {
    final String configured = environmentValue("SIMPLEMATCH_RETAINED_FIX_COMPLETION_FILE");
    if (configured == null || configured.isBlank()) {
      return;
    }
    final Path completionFile = Path.of(configured);
    awaitRelease(completionFile, timeoutSeconds);
    final String expectedExecId = Files.readString(completionFile).trim();
    assertThat(expectedExecId).as("runner-selected final ExecID").isNotBlank();
    final ExecutionReport completed =
        expectedExecId.equals(initialReport.getString(ExecID.FIELD))
            ? initialReport
            : application.awaitExecutionReport(
                initialReport.getString(ClOrdID.FIELD),
                timeoutSeconds,
                report -> expectedExecId.equals(report.getOptionalString(ExecID.FIELD).orElse("")));
    writeEvidence(
        requiredPath("SIMPLEMATCH_RETAINED_FIX_COMPLETION_EVIDENCE"),
        completed,
        sentAtEpochMs,
        accountId,
        timeInForce,
        completed);
  }

  private void awaitRelease(Path releaseFile, int timeoutSeconds) throws Exception {
    final long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds);
    while (System.nanoTime() < deadlineNanos) {
      if (Files.exists(releaseFile)) {
        return;
      }
      Thread.sleep(20L);
    }
    throw new AssertionError("FIX submission release file was not observed before the deadline");
  }

  private NewOrderSingle newOrder(
      String clOrdId,
      String symbol,
      String quantity,
      String price,
      String accountId,
      String timeInForce) {
    final NewOrderSingle order = new NewOrderSingle();
    order.setString(ClOrdID.FIELD, clOrdId);
    order.setString(Symbol.FIELD, symbol);
    order.setString(OrderQty.FIELD, quantity);
    order.setChar(OrdType.FIELD, '2');
    order.setString(Price.FIELD, price);
    order.setChar(TimeInForce.FIELD, timeInForce.charAt(0));
    order.setChar(HandlInst.FIELD, '1');
    order.setString(TransactTime.FIELD, FIX_TIMESTAMP.format(Instant.now()));
    order.setString(Account.FIELD, accountId);
    return order;
  }

  private Path writeInitiatorConfig(
      Path stateDir,
      String host,
      int port,
      String senderCompId,
      String targetCompId,
      Path dictionary)
      throws IOException {
    final Path configPath = stateDir.resolve("retained-initiator.cfg");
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
            + "SocketConnectHost="
            + host
            + "\n"
            + "SocketConnectPort="
            + port
            + "\n"
            + "ReconnectInterval=2\n"
            + "ResetOnLogon=N\n"
            + "ResetOnLogout=N\n"
            + "ResetOnDisconnect=N\n"
            + "FileStorePath="
            + stateDir.resolve("store")
            + "\n"
            + "FileLogPath="
            + stateDir.resolve("log")
            + "\n"
            + "[SESSION]\n"
            + "SenderCompID="
            + senderCompId
            + "\n"
            + "TargetCompID="
            + targetCompId
            + "\n");
    return configPath;
  }

  private void writeEvidence(
      Path path,
      ExecutionReport report,
      long sentAtEpochMs,
      String accountId,
      String timeInForce,
      ExecutionReport terminalReport)
      throws Exception {
    final String json =
        "{\n"
            + "  \"phase\":\"SUBMIT\",\n"
            + "  \"clOrdId\":\""
            + jsonEscape(report.getString(ClOrdID.FIELD))
            + "\",\n"
            + "  \"accountId\":\""
            + jsonEscape(accountId)
            + "\",\n"
            + "  \"orderId\":\""
            + jsonEscape(report.getString(OrderID.FIELD))
            + "\",\n"
            + "  \"execId\":\""
            + jsonEscape(report.getString(ExecID.FIELD))
            + "\",\n"
            + "  \"execType\":\""
            + jsonEscape(report.getString(ExecType.FIELD))
            + "\",\n"
            + "  \"ordStatus\":\""
            + jsonEscape(report.getString(OrdStatus.FIELD))
            + "\",\n"
            + "  \"timeInForce\":\""
            + jsonEscape(timeInForce)
            + "\",\n"
            + "  \"terminalExecType\":\""
            + jsonEscape(terminalReport == null ? "" : terminalReport.getString(ExecType.FIELD))
            + "\",\n"
            + "  \"terminalOrdStatus\":\""
            + jsonEscape(terminalReport == null ? "" : terminalReport.getString(OrdStatus.FIELD))
            + "\",\n"
            + "  \"text\":\""
            + jsonEscape(optionalText(report))
            + "\",\n"
            + "  \"msgSeqNum\":"
            + report.getHeader().getInt(MsgSeqNum.FIELD)
            + ",\n"
            + "  \"sentAtEpochMs\":"
            + sentAtEpochMs
            + "\n"
            + "}\n";
    final Path temporary = Files.createTempFile(Objects.requireNonNull(
        path.toAbsolutePath().getParent(), "FIX submission path must name a file"),
        "submit-", ".json");
    Files.writeString(temporary, json);
    Files.move(
        temporary, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
  }

  private String optionalText(ExecutionReport report) throws FieldNotFound {
    return report.isSetField(Text.FIELD) ? report.getString(Text.FIELD) : "";
  }

  private Path dictionaryPath() {
    final String configured = environmentValue("SIMPLEMATCH_LIVE_FIX_DICTIONARY");
    return Path.of(
            configured == null || configured.isBlank()
                ? workspaceRoot().resolve("config/quickfix/fix-spec/FIX44.xml").toString()
                : configured)
        .toAbsolutePath()
        .normalize();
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

  private Path requiredPath(String name) {
    return Path.of(requiredEnvironment(name)).toAbsolutePath().normalize();
  }

  private String canonicalAccountId(String value) {
    final UUID accountId = UUID.fromString(value);
    assertThat(accountId.toString()).isEqualTo(value.toLowerCase(Locale.ROOT));
    return value;
  }

  private int positivePort(String environmentName) {
    final int port = Integer.parseInt(requiredEnvironment(environmentName));
    assertThat(port).isBetween(1, 65535);
    return port;
  }

  private int integerEnvironment(String name, String fallback, int minimum, int maximum) {
    final int value = Integer.parseInt(environmentOrDefault(name, fallback));
    assertThat(value).isBetween(minimum, maximum);
    return value;
  }

  private String requiredEnvironment(String name) {
    final String value = environmentValue(name);
    if (value == null || value.isBlank()) {
      throw new IllegalStateException(name + " is required for prepared FIX certification");
    }
    return value;
  }

  private String environmentOrDefault(String name, String fallback) {
    final String value = environmentValue(name);
    return value == null || value.isBlank() ? fallback : value;
  }

  /**
   * Supplies the external runner configuration; simulator tests provide an isolated environment.
   */
  protected String environmentValue(String name) {
    return System.getenv(name);
  }

  private String jsonEscape(String value) {
    return value.replace("\\", "\\\\").replace("\"", "\\\"");
  }

  final class PreparedInitiatorApplication implements Application {
    private static final int MAX_DEFERRED_REPORTS = 64;
    private final CountDownLatch logonLatch =
        new CountDownLatch(1);
    private final AtomicReference<SessionID> sessionId = new AtomicReference<>();
    private final LinkedBlockingQueue<Message> applicationMessages = new LinkedBlockingQueue<>();
    private final ArrayDeque<ExecutionReport> deferredReports = new ArrayDeque<>();
    private final FixRecoveryProbe recoveryProbe =
        new FixRecoveryProbe(PreparedFixSubmission.this::environmentValue);

    @Override
    public void onCreate(SessionID createdSessionId) {
      sessionId.compareAndSet(null, createdSessionId);
    }

    @Override
    public void onLogon(SessionID loggedOnSessionId) {
      recoveryProbe.onLogon();
      sessionId.set(loggedOnSessionId);
      logonLatch.countDown();
    }

    @Override
    public void onLogout(SessionID ignored) {
      recoveryProbe.onLogout();
    }

    @Override
    public void toAdmin(Message message, SessionID ignored) {}

    @Override
    public void toApp(Message message, SessionID ignored) throws DoNotSend {}

    @Override
    public void fromAdmin(Message message, SessionID ignored)
        throws FieldNotFound, IncorrectDataFormat, IncorrectTagValue, RejectLogon {}

    @Override
    public void fromApp(Message message, SessionID ignored)
        throws FieldNotFound, IncorrectDataFormat, IncorrectTagValue, UnsupportedMessageType {
      applicationMessages.add(message);
    }

    boolean awaitLogon(int timeoutSeconds) throws InterruptedException {
      return logonLatch.await(timeoutSeconds, TimeUnit.SECONDS);
    }

    List<IocReceipt> collectIocWave(List<IocOrder> orders, long deadline) throws Exception {
      final var receipts = new ArrayList<IocReceipt>(orders.size());
      for (var order : orders) {
        final String id = order.clOrdId();
        final var accepted = awaitExecutionReport(id, remainingSeconds(deadline));
        assertThat(accepted.getChar(ExecType.FIELD))
            .as("Expected pending-new IOC report for %s", id).isEqualTo('A');
        final var terminal = awaitExecutionReport(id, remainingSeconds(deadline));
        assertThat(terminal.getChar(ExecType.FIELD)).isEqualTo('4');
        assertThat(terminal.getChar(OrdStatus.FIELD)).isEqualTo('4');
        assertThat(accepted.getString(OrderID.FIELD)).isEqualTo("O-" + id);
        assertThat(terminal.getString(OrderID.FIELD)).isEqualTo("O-" + id);
        final String acceptedId = accepted.getString(ExecID.FIELD);
        final String terminalId = terminal.getString(ExecID.FIELD);
        assertThat(acceptedId).isNotBlank().isNotEqualTo(terminalId);
        assertThat(terminalId).isNotBlank();
        final int acceptedSeq = accepted.getHeader().getInt(MsgSeqNum.FIELD);
        final int terminalSeq = terminal.getHeader().getInt(MsgSeqNum.FIELD);
        assertThat(acceptedSeq).isPositive();
        assertThat(terminalSeq).isGreaterThan(acceptedSeq);
        receipts.add(new IocReceipt(id, "O-" + id, acceptedId, acceptedSeq,
            terminalId, terminalSeq));
      }
      return List.copyOf(receipts);
    }

    ExecutionReport awaitExecutionReport(String clOrdId, int timeoutSeconds) throws Exception {
      return awaitExecutionReport(clOrdId, timeoutSeconds, ignored -> true);
    }

    ExecutionReport awaitExecutionReport(
        String clOrdId, int timeoutSeconds, Predicate<ExecutionReport> predicate) throws Exception {
      for (var iterator = deferredReports.iterator(); iterator.hasNext();) {
        final var report = iterator.next();
        if (matches(report, clOrdId, predicate)) {
          iterator.remove();
          return report;
        }
      }
      final long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds);
      while (System.nanoTime() < deadlineNanos) {
        final long remainingNanos = deadlineNanos - System.nanoTime();
        final Message message =
            applicationMessages.poll(
                Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remainingNanos)), TimeUnit.MILLISECONDS);
        if (message == null) {
          break;
        }
        if (!message.getHeader().getString(MsgType.FIELD).equals(ExecutionReport.MSGTYPE)) {
          continue;
        }
        final ExecutionReport report = (ExecutionReport) message;
        if (matches(report, clOrdId, predicate)) {
          return report;
        }
        if (deferredReports.size() == MAX_DEFERRED_REPORTS) {
          throw new IllegalStateException("Too many unmatched FIX ExecutionReports");
        }
        deferredReports.addLast(report);
      }
      throw new AssertionError("expected FIX ExecutionReport was not observed before the deadline");
    }

    private boolean matches(ExecutionReport report, String clOrdId,
        Predicate<ExecutionReport> predicate) throws FieldNotFound {
      return report.getString(ClOrdID.FIELD).equals(clOrdId) && predicate.test(report);
    }

    SessionID sessionId() {
      return sessionId.get();
    }
  }
}
