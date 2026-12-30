package com.simplematch.riskservice.admission;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.accountservice.config.AccountServiceProperties;
import com.simplematch.accountservice.grpc.GrpcReservationService;
import com.simplematch.accountservice.outbox.ProtobufAccountLifecycleEventEncoder;
import com.simplematch.accountservice.reservation.ReservationService;
import com.simplematch.accountservice.store.JdbcAccountAuthorityLifecycleWriter;
import com.simplematch.accountservice.store.JdbcAccountAuthorityReader;
import com.simplematch.accountservice.store.JdbcAccountOutboxRepository;
import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.marketreference.ArtifactIdentity;
import com.simplematch.proto.v1.Currency;
import com.simplematch.proto.v1.EventMetadata;
import com.simplematch.proto.v1.OrderType;
import com.simplematch.proto.v1.SessionState;
import com.simplematch.proto.v1.Side;
import com.simplematch.proto.v1.TimeInForce;
import com.simplematch.proto.v1.VenueInstrument;
import com.simplematch.proto.v1.risk.AdmissionOutcomeStatus;
import com.simplematch.proto.v1.risk.CancelOrderCommand;
import com.simplematch.proto.v1.risk.GetAdmissionOutcomeRequest;
import com.simplematch.proto.v1.risk.NewOrderCommand;
import com.simplematch.proto.v1.risk.OrderAdmissionServiceGrpc;
import com.simplematch.riskservice.grpc.GrpcAdmissionCommandValidator;
import com.simplematch.riskservice.grpc.GrpcOrderAdmissionService;
import com.simplematch.riskservice.outbox.OutboxRecord;
import com.simplematch.riskservice.outbox.OutboxRepository;
import com.simplematch.riskservice.store.JdbcAdmissionJournalRepository;
import com.simplematch.riskservice.store.JdbcOutboxRepository;
import io.grpc.ForwardingServerCall;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;

/** Verifies Account v2 idempotency across a Risk local transaction failure and recovery. */
class AccountReservationSagaRecoveryIntegrationTest {
  private static final Clock CLOCK =
      Clock.fixed(Instant.parse("2026-07-28T01:00:00Z"), ZoneOffset.UTC);
  private static final LocalDate TRADING_DAY = LocalDate.of(2026, 7, 28);
  private static final UUID ACCOUNT_ID =
      UUID.fromString("0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c13");
  private static final UUID ORDER_ID =
      UUID.fromString("0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c11");
  private static final UUID COMMAND_ID = ORDER_ID;
  private static final ArtifactIdentity ARTIFACT_IDENTITY =
      new ArtifactIdentity(
          TRADING_DAY, "559b20a59b27576d983eb1b45737f9714c9a3b21f44c2bfb119cf0190f12a2e2");

  private JdbcTemplate accountJdbc;
  private JdbcTemplate riskJdbc;
  private Server accountServer;
  private ManagedChannel accountChannel;
  private OrderAdmissionService admissions;
  private PendingAdmissionRecovery recovery;
  private FailingOutboxRepository riskOutbox;

  @BeforeEach
  void setUp() throws Exception {
    final DriverManagerDataSource accountDataSource =
        PostgresTestDatabase.create("account-service");
    migrate(accountDataSource, "account-service");
    accountJdbc = new JdbcTemplate(accountDataSource);
    final var eventEncoder = new ProtobufAccountLifecycleEventEncoder();
    final ReservationService accounts =
        new ReservationService(
            new JdbcAccountAuthorityReader(accountJdbc),
            new JdbcAccountAuthorityLifecycleWriter(
                accountJdbc, new JdbcAccountOutboxRepository(accountJdbc), eventEncoder),
            CLOCK,
            new AccountServiceProperties(8, 2, TRADING_DAY));
    accounts.provisionLimit(ACCOUNT_ID.toString(), TRADING_DAY, new BigDecimal("10000"));
    accountServer =
        ServerBuilder.forPort(0)
            .addService(new GrpcReservationService(accounts))
            .build()
            .start();

    final DriverManagerDataSource riskDataSource =
        PostgresTestDatabase.create("risk-service");
    migrate(riskDataSource, "risk-service");
    riskJdbc = new JdbcTemplate(riskDataSource);
    final TransactionTemplate transactionTemplate =
        new TransactionTemplate(new DataSourceTransactionManager(riskDataSource));
    transactionTemplate.setTimeout(8);
    riskOutbox = new FailingOutboxRepository(new JdbcOutboxRepository(riskJdbc));
    final AdmissionLifecycleTransactions lifecycleTransactions =
        AdmissionLifecycleTransactions.builder(
                new JdbcAdmissionJournalRepository(riskJdbc),
                new AdmissionOutboxPublisher(
                    riskOutbox, new AdmissionOutboxFactory("matching.commands", CLOCK)),
                (command, at) ->
                    AdmissionDeliveryRoute.assigned(ARTIFACT_IDENTITY, "stable-v2", 3),
                transactionTemplate)
            .clock(CLOCK)
            .sessionGate(
                new AdmissionLifecycleTransactions.SessionAdmissionGate() {
                  @Override
                  public void acquireSharedLock() {
                    riskOutbox.lockSessionGate(false);
                  }

                  @Override
                  public boolean isSessionClosed() {
                    return false;
                  }
                })
            .build();
    accountChannel = ManagedChannelBuilder.forAddress("localhost", accountServer.getPort())
        .usePlaintext().build();
    final var accountClient = new GrpcAccountReservationClient(accountChannel);
    admissions =
        new OrderAdmissionService(
            lifecycleTransactions,
            accountClient,
            new NoopBackpressurePolicy());
    recovery = new PendingAdmissionRecovery(accountClient, lifecycleTransactions);
  }

  @AfterEach
  void tearDown() throws Exception {
    if (accountChannel != null) {
      accountChannel.shutdownNow();
      assertThat(accountChannel.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
    }
    if (accountServer != null) {
      accountServer.shutdownNow();
      assertThat(accountServer.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
    }
  }

  @DisplayName("remote success followed by local failure recovers without a second reservation")
  @Test
  void recoversRemoteSuccessAfterRiskFinalizationFailure() {
    final NewOrderCommand command = command();
    final AdmissionCommand validatedCommand = new GrpcAdmissionCommandValidator().validate(command);
    riskOutbox.failNextInsert();

    assertThatThrownBy(() -> admissions.admitNewOrder(validatedCommand))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("simulated Risk outbox outage");
    assertThat(riskState()).isEqualTo("PENDING");
    assertThat(count(riskJdbc, "risk_service.outbox")).isZero();
    assertThat(count(accountJdbc, "account_service.account_reservations")).isEqualTo(1);
    assertThat(count(accountJdbc, "account_service.outbox")).isEqualTo(3);

    agePendingAdmission();

    assertThat(recovery.recover()).isEqualTo(1);
    assertThat(riskState()).isEqualTo("ACCEPTED");
    assertThat(count(riskJdbc, "risk_service.outbox")).isEqualTo(1);
    assertThat(count(accountJdbc, "account_service.account_reservations")).isEqualTo(1);
    assertThat(count(accountJdbc, "account_service.outbox")).isEqualTo(3);
    assertThat(accountJdbc.queryForObject(
            "SELECT available_notional FROM account_service.account_limits", BigDecimal.class))
        .isEqualByComparingTo("9000");
    assertThat(
            riskJdbc.queryForObject(
                "SELECT command_id FROM risk_service.admission_journal", UUID.class))
        .isEqualTo(ORDER_ID);
    assertThat(recovery.recover()).isZero();
  }

  @Test
  void lostTerminalRepliesReconcileAndReplayWithoutDuplicateAdmission() throws Exception {
    final NewOrderCommand order = command();
    final CancelOrderCommand cancel = CancelOrderCommand.newBuilder()
        .setCommandId("0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c14")
        .setOrderId(order.getOrderId()).setAccountId(order.getAccountId())
        .setInstrument(order.getInstrument()).setSide(order.getSide())
        .setOrigClOrdId(order.getClOrdId()).setClOrdId("CXL-1")
        .setSenderCompId(order.getSenderCompId()).setTargetCompId(order.getTargetCompId())
        .setTradingDay(order.getTradingDay()).setSessionState(order.getSessionState()).build();
    final Server server = ServerBuilder.forPort(0)
        .addService(new GrpcOrderAdmissionService(admissions, CLOCK))
        .intercept(loseFirstSubmissionReplies()).build().start();
    final ManagedChannel channel = ManagedChannelBuilder.forAddress("localhost", server.getPort())
        .usePlaintext().disableRetry().build();
    try {
      final var stub = OrderAdmissionServiceGrpc.newBlockingStub(channel);
      assertThatThrownBy(() -> stub.withDeadlineAfter(5, TimeUnit.SECONDS).submitNewOrder(order))
          .isInstanceOf(StatusRuntimeException.class)
          .satisfies(failure -> assertThat(Status.fromThrowable(failure).getCode())
              .isEqualTo(Status.Code.UNAVAILABLE));
      assertThat(riskState()).isEqualTo("ACCEPTED");
      assertAdmissionFacts(1);
      assertAcceptedOutcome(stub, order.getCommandId());
      assertThat(stub.withDeadlineAfter(5, TimeUnit.SECONDS).submitNewOrder(order)
          .getAccepted().getCommandId()).isEqualTo(order.getCommandId());
      assertAdmissionFacts(1);

      assertThatThrownBy(() -> stub.withDeadlineAfter(5, TimeUnit.SECONDS).submitCancel(cancel))
          .isInstanceOf(StatusRuntimeException.class)
          .satisfies(failure -> assertThat(Status.fromThrowable(failure).getCode())
              .isEqualTo(Status.Code.UNAVAILABLE));
      assertAdmissionFacts(2);
      assertAcceptedOutcome(stub, cancel.getCommandId());
      assertThat(stub.withDeadlineAfter(5, TimeUnit.SECONDS).submitCancel(cancel)
          .getAccepted().getCommandId()).isEqualTo(cancel.getCommandId());
      assertAdmissionFacts(2);
    } finally {
      channel.shutdownNow();
      server.shutdownNow();
      assertThat(channel.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
      assertThat(server.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
    }
  }

  private void assertAdmissionFacts(int admittedCommands) {
    assertThat(count(riskJdbc, "risk_service.admission_journal")).isEqualTo(admittedCommands);
    assertThat(count(riskJdbc, "risk_service.outbox")).isEqualTo(admittedCommands);
    assertThat(count(accountJdbc, "account_service.account_reservations")).isOne();
    assertThat(count(accountJdbc, "account_service.outbox")).isEqualTo(3);
    assertThat(accountJdbc.queryForObject(
        "SELECT count(*) FROM account_service.outbox WHERE aggregate_type = 'account_reservation'",
        Integer.class)).isOne();
    assertThat(accountJdbc.queryForObject(
        "SELECT count(*) FROM account_service.outbox WHERE aggregate_type = 'account_limit'",
        Integer.class)).isEqualTo(2);
    assertThat(accountJdbc.queryForObject(
        "SELECT available_notional FROM account_service.account_limits", BigDecimal.class))
        .isEqualByComparingTo("9000");
  }

  private void assertAcceptedOutcome(
      OrderAdmissionServiceGrpc.OrderAdmissionServiceBlockingStub stub, String commandId) {
    final var outcome = stub.withDeadlineAfter(5, TimeUnit.SECONDS).getAdmissionOutcome(
        GetAdmissionOutcomeRequest.newBuilder().setCommandId(commandId).build());
    assertThat(outcome.getCommandId()).isEqualTo(commandId);
    assertThat(outcome.getOrderId()).isEqualTo(ORDER_ID.toString());
    assertThat(outcome.getStatus())
        .isEqualTo(AdmissionOutcomeStatus.ADMISSION_OUTCOME_STATUS_ACCEPTED);
  }

  private static ServerInterceptor loseFirstSubmissionReplies() {
    final Set<String> lost = ConcurrentHashMap.newKeySet();
    return new ServerInterceptor() {
      @Override
      public <RequestT, ResponseT> ServerCall.Listener<RequestT> interceptCall(
          ServerCall<RequestT, ResponseT> call, Metadata headers,
          ServerCallHandler<RequestT, ResponseT> next) {
        final String method = call.getMethodDescriptor().getFullMethodName();
        if ((!method.equals(OrderAdmissionServiceGrpc.getSubmitNewOrderMethod().getFullMethodName())
            && !method.equals(
                OrderAdmissionServiceGrpc.getSubmitCancelMethod().getFullMethodName()))
            || !lost.add(method)) {
          return next.startCall(call, headers);
        }
        // The real application commits before producing its successful reply.
        return next.startCall(new ForwardingServerCall.SimpleForwardingServerCall<>(call) {
          @Override
          public void sendHeaders(Metadata responseHeaders) {}

          @Override
          public void sendMessage(ResponseT message) {}

          @Override
          public void close(Status status, Metadata trailers) {
            super.close(status.isOk() ? Status.UNAVAILABLE : status, trailers);
          }
        }, headers);
      }
    };
  }

  private void agePendingAdmission() {
    riskJdbc.update(
        "UPDATE risk_service.admission_journal SET created_at_unix_ms = 0, updated_at_unix_ms = 0");
  }

  private String riskState() {
    return riskJdbc.queryForObject(
        "SELECT state FROM risk_service.admission_journal", String.class);
  }

  private int count(JdbcTemplate jdbc, String table) {
    return jdbc.queryForObject("SELECT COUNT(*) FROM " + table, Integer.class);
  }

  private NewOrderCommand command() {
    return NewOrderCommand.newBuilder()
        .setMetadata(
            EventMetadata.newBuilder()
                .setEventId(COMMAND_ID.toString())
                .setCreatedAtUnixMs(CLOCK.millis())
                .setSourceService("risk-service")
                .setCorrelationId(COMMAND_ID.toString())
                .build())
        .setCommandId(COMMAND_ID.toString())
        .setOrderId(ORDER_ID.toString())
        .setAccountId(ACCOUNT_ID.toString())
        .setInstrument(VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2330").build())
        .setSide(Side.SIDE_BUY)
        .setQuantityShares(10)
        .setLimitPriceUnits(1_000_000)
        .setOrderType(OrderType.ORDER_TYPE_LIMIT)
        .setTif(TimeInForce.TIME_IN_FORCE_ROD)
        .setCurrency(Currency.CURRENCY_TWD)
        .setTradingDay(TRADING_DAY.toString())
        .setSessionState(SessionState.SESSION_STATE_CONTINUOUS)
        .setSenderCompId("SENDER")
        .setTargetCompId("TARGET")
        .setClOrdId("CL-1")
        .build();
  }

  private void migrate(DriverManagerDataSource dataSource, String service) {
    Flyway.configure()
        .dataSource(dataSource)
        .schemas(service.replace('-', '_'))
        .defaultSchema(service.replace('-', '_'))
        .locations("classpath:db/migration/" + service)
        .load()
        .migrate();
  }

  private static final class FailingOutboxRepository implements OutboxRepository {
    private final OutboxRepository delegate;
    private boolean failNext;

    private FailingOutboxRepository(OutboxRepository delegate) {
      this.delegate = delegate;
    }

    private void failNextInsert() {
      failNext = true;
    }

    @Override
    public void insert(OutboxRecord record) {
      if (failNext) {
        failNext = false;
        throw new IllegalStateException("simulated Risk outbox outage");
      }
      delegate.insert(record);
    }

    @Override
    public boolean insertIfAbsent(OutboxRecord record) {
      return delegate.insertIfAbsent(record);
    }

    @Override
    public int countExisting(List<UUID> commandIds) {
      return delegate.countExisting(commandIds);
    }

    @Override
    public void lockSessionGate(boolean exclusive) {
      delegate.lockSessionGate(exclusive);
    }
  }
}
