package com.simplematch.quickfixgateway.fix;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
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
import quickfix.field.OrigClOrdID;
import quickfix.field.Price;
import quickfix.field.Side;
import quickfix.field.Symbol;
import quickfix.field.Text;
import quickfix.field.TimeInForce;
import quickfix.field.TransactTime;
import quickfix.fix44.ExecutionReport;
import quickfix.fix44.NewOrderSingle;
import quickfix.fix44.OrderCancelRequest;

/**
 * Exercises public FIX submissions through a retained, authenticated client session.
 */
public final class PreparedFixSubmission {
  private static final DateTimeFormatter FIX_TIMESTAMP =
      DateTimeFormatter.ofPattern("yyyyMMdd-HH:mm:ss.SSS")
          .withLocale(Locale.ROOT)
          .withZone(ZoneOffset.UTC);

  private final Map<String, String> configuration;

  /** Captures the caller's configuration before the session starts. */
  public PreparedFixSubmission(Map<String, String> configuration) {
    this.configuration = Map.copyOf(configuration);
  }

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

  /**
   * Sends each bounded wave before waiting for any of its replies, using one real TLS session.
   * The caller selects genuine routed orders and independently verifies all durable effects.
   * Requalifies admission between completed waves without splitting the FIX session.
   */
  public List<IocReceipt> runIocBatch(List<IocOrder> requested, int waveSize,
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
    try (var session = openSession(timeout)) {
      final var application = session.application;
      final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeout);
      final var receipts = new ArrayList<IocReceipt>(orders.size());
      for (int start = 0; start < orders.size(); start += waveSize) {
        final var wave = orders.subList(start, Math.min(orders.size(), start + waveSize));
        for (var input : wave) {
          remainingSeconds(deadline);
          final var order = newOrder(new LimitOrderSpec(
              input.clOrdId(),
              input.symbol(),
              Long.toString(input.quantity()),
              BigDecimal.valueOf(input.priceUnits(), 4).toPlainString(),
              input.accountId().toString(),
              "3"));
          order.setChar(Side.FIELD, '1');
          session.send(order);
        }
        if (start == 0) {
          firstWaveSent.countDown();
        }
        receipts.addAll(application.collectIocWave(wave, deadline));
        if (start + wave.size() < orders.size()) {
          betweenWaves.call();
          remainingSeconds(deadline);
        }
      }
      remainingSeconds(deadline);
      return List.copyOf(receipts);
    }
  }

  static int remainingSeconds(long deadline) throws TimeoutException {
    final long nanos = deadline - System.nanoTime();
    if (nanos <= 0L) {
      throw new TimeoutException("FIX operation deadline expired");
    }
    return Math.toIntExact(Math.ceilDiv(nanos, TimeUnit.SECONDS.toNanos(1)));
  }

  /** Opens the configured real FIX session for sequential report consumption. */
  public PreparedSession openSession(int timeoutSeconds) throws Exception {
    final Path stateDir = requiredPath("SIMPLEMATCH_RETAINED_FIX_STATE_DIR");
    final Path dictionary = dictionaryPath();
    Files.createDirectories(stateDir);
    assertThat(dictionary).exists().isRegularFile();
    final var settings = new SessionSettings();
    settings.setString("ConnectionType", "initiator");
    settings.setString(SessionSettings.BEGINSTRING, "FIX.4.4");
    settings.setBool("UseDataDictionary", true);
    settings.setString("DataDictionary", dictionary.toString());
    settings.setLong("HeartBtInt", 5);
    settings.setString("StartTime", "00:00:00");
    settings.setString("EndTime", "23:59:59");
    settings.setString("SocketConnectHost", requiredEnvironment("SIMPLEMATCH_LIVE_FIX_HOST"));
    settings.setLong("SocketConnectPort", positivePort("SIMPLEMATCH_LIVE_FIX_PORT"));
    settings.setLong("ReconnectInterval", 2);
    settings.setBool("ResetOnLogon", false);
    settings.setBool("ResetOnLogout", false);
    settings.setBool("ResetOnDisconnect", false);
    settings.setString("FileStorePath", stateDir.resolve("store").toString());
    settings.setString("FileLogPath", stateDir.resolve("log").toString());
    final String sender = environmentOrDefault("SIMPLEMATCH_LIVE_FIX_SENDER_COMP_ID", "T123401");
    final String target = environmentOrDefault("SIMPLEMATCH_LIVE_FIX_TARGET_COMP_ID",
        "XTAI");
    final var sessionId = new SessionID("FIX.4.4", sender.strip(), target.strip());
    settings.setString(sessionId, SessionSettings.SENDERCOMPID, sender);
    settings.setString(sessionId, SessionSettings.TARGETCOMPID, target);
    FixInitiatorSecurity.configure(settings, configuration::get);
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
      return new PreparedSession(sessionId, application, wireObserver, initiator);
    } catch (Exception | Error failure) {
      try {
        initiator.stop(true);
      } catch (RuntimeException | Error cleanup) {
        failure.addSuppressed(cleanup);
      }
      throw failure;
    }
  }

  private NewOrderSingle configuredOrder() {
    final String accountId =
        canonicalAccountId(requiredEnvironment("SIMPLEMATCH_LIVE_FIX_ACCOUNT_ID"));
    final String side = environmentOrDefault("SIMPLEMATCH_LIVE_FIX_SIDE", "1");
    assertThat(side).as("FIX Side").isIn("1", "2");
    final String timeInForce = environmentOrDefault("SIMPLEMATCH_LIVE_FIX_TIME_IN_FORCE", "0");
    assertThat(timeInForce).as("FIX TimeInForce").isIn("0", "3", "4");
    final var order = newOrder(new LimitOrderSpec(
        requiredEnvironment("SIMPLEMATCH_LIVE_FIX_CL_ORD_ID"),
        requiredEnvironment("SIMPLEMATCH_LIVE_FIX_SYMBOL"),
        requiredEnvironment("SIMPLEMATCH_LIVE_FIX_QUANTITY"),
        requiredEnvironment("SIMPLEMATCH_LIVE_FIX_PRICE"),
        accountId,
        timeInForce));
    order.setChar(Side.FIELD, side.charAt(0));
    return order;
  }

  /** Actual FIX reply fields, without exposing QuickFIX/J to fixture consumers. */
  public record FixReceipt(String clOrdId, String orderId, String execId,
      char execType, char ordStatus, int msgSeqNum) {
    private static FixReceipt from(ExecutionReport report) throws FieldNotFound {
      return new FixReceipt(report.getString(ClOrdID.FIELD), report.getString(OrderID.FIELD),
          report.getString(ExecID.FIELD), report.getChar(ExecType.FIELD),
          report.getChar(OrdStatus.FIELD), report.getHeader().getInt(MsgSeqNum.FIELD));
    }
  }

  /** Owns the live initiator and its existing callback queue until the caller closes it. */
  public final class PreparedSession implements AutoCloseable {
    private final SessionID sessionId;
    private final PreparedInitiatorApplication application;
    private final FixWireLogObserver wireObserver;
    private final SocketInitiator initiator;
    private final long readyNanos = System.nanoTime();
    private NewOrderSingle initialOrder;
    private ExecutionReport initialReport;
    private long receiptNanos;
    private boolean closed;

    private PreparedSession(SessionID sessionId, PreparedInitiatorApplication application,
        FixWireLogObserver wireObserver, SocketInitiator initiator) {
      this.sessionId = sessionId;
      this.application = application;
      this.wireObserver = wireObserver;
      this.initiator = initiator;
    }

    /** Sends the configured order and returns its first correlated wire report. */
    public FixReceipt submit(int timeoutSeconds) throws Exception {
      assertThat(timeoutSeconds).isPositive();
      final int limit = phaseLimit(readyNanos);
      return FixReceipt.from(submitOrder(configuredOrder(), Math.min(timeoutSeconds, limit)));
    }

    /** Returns only the report selected by the independent durable delivery identity. */
    public FixReceipt awaitDelivery(String execId, int timeoutSeconds) throws Exception {
      assertThat(timeoutSeconds).isPositive();
      final int limit = phaseLimit(receiptNanos);
      return FixReceipt.from(selectedDelivery(execId, Math.min(timeoutSeconds, limit)));
    }

    /** Submits a distinct order and requires its market-interruption rejection. */
    public FixReceipt rejectWhileInterrupted(int timeoutSeconds) throws Exception {
      final int limit = phaseLimit(receiptNanos);
      assertThat(timeoutSeconds).isPositive();
      final var report = rejectOrder(Math.min(timeoutSeconds, limit));
      assertThat(report.getString(Text.FIELD)).startsWith("MARKET_INTERRUPTED: ");
      return FixReceipt.from(report);
    }

    /** Replays both actual retained replies and retries the unchanged original order. */
    public void recover(FixReceipt completed, Duration budget) throws Exception {
      requireOpen();
      application.recoveryProbe.recover(
          sessionId,
          new FixRecoveryProbe.RetainedOrder(
              Objects.requireNonNull(initialOrder),
              FixReceipt.from(Objects.requireNonNull(initialReport)),
              completed),
          wireObserver,
          budget);
    }

    /** Cancels the original order through its retained authenticated session. */
    public FixReceipt cancel(Duration budget) throws Exception {
      requireOpen();
      final long deadline = System.nanoTime() + budget.toNanos();
      remainingSeconds(deadline);
      final var order = Objects.requireNonNull(initialOrder, "FIX order not submitted");
      final String originalId = order.getString(ClOrdID.FIELD);
      final var request = new OrderCancelRequest();
      request.getHeader().setString(50, order.getHeader().getString(50));
      request.setString(ClOrdID.FIELD, "CAN-" + originalId);
      request.setString(OrigClOrdID.FIELD, originalId);
      request.setString(Account.FIELD, order.getString(Account.FIELD));
      request.setString(Symbol.FIELD, order.getString(Symbol.FIELD));
      request.setString(OrderQty.FIELD, order.getString(OrderQty.FIELD));
      request.setChar(Side.FIELD, order.getChar(Side.FIELD));
      request.setField(new TransactTime(LocalDateTime.now(ZoneOffset.UTC)));
      send(request);
      final var report = application.awaitCancellation(originalId, remainingSeconds(deadline));
      remainingSeconds(deadline);
      return FixReceipt.from(report);
    }

    private int phaseLimit(long startedNanos) throws TimeoutException {
      requireOpen();
      final int limit =
          integerEnvironment("SIMPLEMATCH_RETAINED_FIX_TIMEOUT_SECONDS", "60", 1, 300);
      if (System.nanoTime() - startedNanos >= TimeUnit.SECONDS.toNanos(limit)) {
        throw new TimeoutException("Prepared FIX handoff deadline expired");
      }
      return limit;
    }

    private ExecutionReport submitOrder(NewOrderSingle order, int timeoutSeconds) throws Exception {
      if (initialOrder != null) {
        throw new IllegalStateException("Prepared FIX order already submitted");
      }
      initialOrder = order;
      order.setString(TransactTime.FIELD, FIX_TIMESTAMP.format(Instant.now()));
      send(order);
      initialReport = application.awaitExecutionReport(order.getString(ClOrdID.FIELD),
          timeoutSeconds);
      receiptNanos = System.nanoTime();
      return initialReport;
    }

    private ExecutionReport rejectOrder(int timeoutSeconds) throws Exception {
      final var rejected = (NewOrderSingle) Objects.requireNonNull(initialOrder).clone();
      final String identity = "REJ-" + rejected.getString(ClOrdID.FIELD);
      rejected.setString(ClOrdID.FIELD, identity);
      send(rejected);
      final var report = application.awaitExecutionReport(identity, timeoutSeconds);
      assertThat(report.getChar(ExecType.FIELD)).isEqualTo('8');
      assertThat(report.getChar(OrdStatus.FIELD)).isEqualTo('8');
      return report;
    }

    private ExecutionReport selectedDelivery(String expectedExecId, int timeoutSeconds)
        throws Exception {
      assertThat(expectedExecId).as("runner-selected final ExecID").isNotBlank();
      final var report = Objects.requireNonNull(initialReport, "FIX order not submitted");
      return expectedExecId.equals(report.getString(ExecID.FIELD))
          ? report
          : application.awaitExecutionReport(report.getString(ClOrdID.FIELD), timeoutSeconds,
              candidate -> expectedExecId.equals(candidate.getOptionalString(ExecID.FIELD)
                  .orElse("")));
    }

    private synchronized void requireOpen() {
      if (closed) {
        throw new IllegalStateException("Prepared FIX session is closed");
      }
    }

    private synchronized void send(Message order) throws Exception {
      requireOpen();
      if (Thread.currentThread().isInterrupted()) {
        throw new InterruptedException("Prepared FIX submission interrupted");
      }
      assertThat(Session.sendToTarget(order, sessionId)).isTrue();
    }

    @Override
    public synchronized void close() {
      if (!closed) {
        closed = true;
        initiator.stop(true);
      }
    }
  }

  private record LimitOrderSpec(
      String clOrdId,
      String symbol,
      String quantity,
      String price,
      String accountId,
      String timeInForce) {}

  private NewOrderSingle newOrder(LimitOrderSpec spec) {
    final NewOrderSingle order = new NewOrderSingle();
    order.getHeader().setString(50,
        environmentOrDefault("SIMPLEMATCH_LIVE_FIX_BROKER_CODE", "1234"));
    order.setString(ClOrdID.FIELD, spec.clOrdId());
    order.setString(Symbol.FIELD, spec.symbol());
    order.setString(OrderQty.FIELD, spec.quantity());
    order.setChar(OrdType.FIELD, '2');
    order.setString(Price.FIELD, spec.price());
    order.setChar(TimeInForce.FIELD, spec.timeInForce().charAt(0));
    order.setChar(HandlInst.FIELD, '1');
    order.setString(TransactTime.FIELD, FIX_TIMESTAMP.format(Instant.now()));
    order.setString(Account.FIELD, spec.accountId());
    return order;
  }

  private Path dictionaryPath() {
    final String configured = configuration.get("SIMPLEMATCH_LIVE_FIX_DICTIONARY");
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
    final String value = configuration.get(name);
    if (value == null || value.isBlank()) {
      throw new IllegalStateException(name + " is required for prepared FIX certification");
    }
    return value;
  }

  private String environmentOrDefault(String name, String fallback) {
    final String value = configuration.get(name);
    return value == null || value.isBlank() ? fallback : value;
  }

  static final class PreparedInitiatorApplication implements Application {
    private static final int MAX_DEFERRED_REPORTS = 64;
    private final CountDownLatch logonLatch =
        new CountDownLatch(1);
    private final LinkedBlockingQueue<Message> applicationMessages = new LinkedBlockingQueue<>();
    private final ArrayDeque<ExecutionReport> deferredReports = new ArrayDeque<>();
    private final FixRecoveryProbe recoveryProbe = new FixRecoveryProbe();

    @Override
    public void onCreate(SessionID ignored) {}

    @Override
    public void onLogon(SessionID ignored) {
      recoveryProbe.onLogon();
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

    ExecutionReport awaitCancellation(String clOrdId, int timeoutSeconds) throws Exception {
      return awaitExecutionReport(clOrdId, timeoutSeconds,
          report -> "4".equals(report.getOptionalString(ExecType.FIELD).orElse(""))
              && "4".equals(report.getOptionalString(OrdStatus.FIELD).orElse("")));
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
  }
}
