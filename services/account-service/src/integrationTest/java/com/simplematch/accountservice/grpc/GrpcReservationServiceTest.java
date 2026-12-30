package com.simplematch.accountservice.grpc;

import com.simplematch.accountservice.AccountTestConstants;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.simplematch.accountservice.config.AccountServiceProperties;
import com.simplematch.accountservice.outbox.ProtobufAccountLifecycleEventEncoder;
import com.simplematch.accountservice.reservation.ReservationService;
import com.simplematch.accountservice.reservation.ReservationInvariantException;
import com.simplematch.accountservice.reservation.ReserveOperation;
import com.simplematch.accountservice.store.JdbcAccountAuthorityLifecycleWriter;
import com.simplematch.accountservice.store.JdbcAccountAuthorityReader;
import com.simplematch.accountservice.store.JdbcAccountOutboxRepository;
import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.contracts.TestStreamObserver;
import com.simplematch.proto.v1.EventMetadata;
import com.simplematch.proto.v1.Side;
import com.simplematch.proto.v1.VenueInstrument;
import com.simplematch.proto.v1.account.AccountLifecycleEvent;
import com.simplematch.proto.v1.account.AccountLifecycleState;
import com.simplematch.proto.v1.account.ReservationAction;
import com.simplematch.proto.v1.account.ReservationCommand;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.concurrent.atomic.AtomicReference;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.test.jdbc.JdbcTestUtils;

class GrpcReservationServiceTest {
  private static final Clock FIXED_CLOCK = Clock.fixed(Instant.ofEpochMilli(100L), ZoneOffset.UTC);
  private static final String COMMAND_ID = "01971cbe-0f5a-7c69-9d6c-8e7f6a5b4c3d";
  private static final String ORDER_ID = "01971cbe-0f5a-7c69-9d6c-8e7f6a5b4c3e";
  private static final String ACCOUNT_ID = AccountTestConstants.ACCOUNT_ID;

  private JdbcTemplate jdbcTemplate;
  private GrpcReservationService service;
  private ReservationService application;

  @BeforeEach
  void setUp() {
    application = mock(ReservationService.class);
    service = new GrpcReservationService(application);
  }

  private void usePostgres() {
    final DriverManagerDataSource dataSource = PostgresTestDatabase.create("account-service");
    jdbcTemplate = new JdbcTemplate(dataSource);
    Flyway.configure()
        .dataSource(dataSource)
        .schemas("account_service")
        .defaultSchema("account_service")
        .locations("classpath:db/migration/account-service")
        .load()
        .migrate();
    final var encoder = new ProtobufAccountLifecycleEventEncoder();
    final ReservationService reservationService =
        new ReservationService(
            new JdbcAccountAuthorityReader(jdbcTemplate),
            new JdbcAccountAuthorityLifecycleWriter(
                jdbcTemplate, new JdbcAccountOutboxRepository(jdbcTemplate), encoder),
            FIXED_CLOCK,
            new AccountServiceProperties(8, 2, LocalDate.of(2026, 8, 27)));
    reservationService.provisionLimit(
        ACCOUNT_ID, LocalDate.of(2026, 8, 27), new BigDecimal("10000"));
    service = new GrpcReservationService(reservationService);
  }

  @DisplayName("v2 reserve returns a typed lifecycle outcome and replays equivalent requests")
  @Test
  void reserveReturnsTypedOutcomeAndReplaysEquivalentRequest() {
    usePostgres();
    final ReservationCommand request = validRequest();
    final TestStreamObserver<AccountLifecycleEvent> first = new TestStreamObserver<>();
    final TestStreamObserver<AccountLifecycleEvent> second = new TestStreamObserver<>();

    service.reserve(request, first);
    service.reserve(request, second);

    assertThat(first.error()).isNull();
    assertThat(first.completed()).isTrue();
    assertThat(second.error()).isNull();
    assertThat(second.completed()).isTrue();
    assertThat(second.value()).isEqualTo(first.value());
    assertThat(first.value().getState())
        .isEqualTo(AccountLifecycleState.ACCOUNT_LIFECYCLE_STATE_RESERVED);
    assertThat(first.value().getOrderId()).isEqualTo(ORDER_ID);
    assertThat(first.value().getReservedNotionalUnits()).isEqualTo(10_125_000L);
    assertThat(first.value().getReservedQuantityShares()).isEqualTo(10L);
    assertThat(JdbcTestUtils.countRowsInTable(jdbcTemplate, "account_service.account_reservations"))
        .isEqualTo(1);
  }

  @DisplayName("a response failure after persistence cannot report INVALID_ARGUMENT")
  @Test
  void responseObserverFailureAfterPersistenceIsNotAccountValidation() {
    usePostgres();
    final ReservationCommand request = validRequest();
    final AtomicReference<Throwable> reportedFailure = new AtomicReference<>();
    final StreamObserver<AccountLifecycleEvent> brokenObserver = new StreamObserver<>() {
      @Override
      public void onNext(AccountLifecycleEvent value) {
        throw new IllegalArgumentException("simulated observer failure after persistence");
      }

      @Override
      public void onError(Throwable failure) {
        reportedFailure.set(failure);
      }

      @Override
      public void onCompleted() {
        throw new AssertionError("failed observer must not complete");
      }
    };

    assertThatThrownBy(() -> service.reserve(request, brokenObserver))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("simulated observer failure after persistence");

    assertThat(reportedFailure.get()).isNull();
    assertThat(JdbcTestUtils.countRowsInTable(jdbcTemplate, "account_service.account_reservations"))
        .isEqualTo(1);
    assertThat(JdbcTestUtils.countRowsInTable(jdbcTemplate, "account_service.outbox"))
        .isEqualTo(3);

    final TestStreamObserver<AccountLifecycleEvent> retry = new TestStreamObserver<>();
    service.reserve(request, retry);
    assertThat(retry.error()).isNull();
    assertThat(retry.value().getState())
        .isEqualTo(AccountLifecycleState.ACCOUNT_LIFECYCLE_STATE_RESERVED);
    assertThat(JdbcTestUtils.countRowsInTable(jdbcTemplate, "account_service.account_reservations"))
        .isEqualTo(1);
  }

  @DisplayName("v2 reserve distinguishes conflicting command reuse")
  @Test
  void reserveRejectsConflictingCommandReuse() {
    usePostgres();
    service.reserve(validRequest(), new TestStreamObserver<>());
    final ReservationCommand conflicting =
        validRequest().toBuilder()
            .setQuantityShares(11)
            .setNotionalUnits(11_137_500L)
            .build();
    final TestStreamObserver<AccountLifecycleEvent> observer = new TestStreamObserver<>();

    service.reserve(conflicting, observer);

    assertThat(observer.completed()).isFalse();
    assertThat(observer.value()).isNull();
    assertThat(Status.fromThrowable(observer.error()).getCode())
        .isEqualTo(Status.Code.ALREADY_EXISTS);
  }

  @DisplayName("v2 reserve treats a changed venue as a request conflict")
  @Test
  void reserveRejectsChangedVenueForTheSameCommand() {
    usePostgres();
    service.reserve(validRequest(), new TestStreamObserver<>());
    final ReservationCommand conflicting =
        validRequest()
            .toBuilder()
            .setInstrument(VenueInstrument.newBuilder().setSymbol("2330").setVenueMic("ROCO"))
            .build();
    final TestStreamObserver<AccountLifecycleEvent> observer = new TestStreamObserver<>();

    service.reserve(conflicting, observer);

    assertThat(Status.fromThrowable(observer.error()).getCode())
        .isEqualTo(Status.Code.ALREADY_EXISTS);
    assertThat(
            new JdbcAccountAuthorityReader(jdbcTemplate)
                .findReservationByOrderId(ORDER_ID)
                .orElseThrow()
                .venueMic())
        .isEqualTo("XTAI");
  }

  @DisplayName("v2 reserve rejects non-reserve actions before persistence")
  @Test
  void reserveRejectsUnsupportedAction() {
    final TestStreamObserver<AccountLifecycleEvent> observer = new TestStreamObserver<>();

    service.reserve(
        validRequest().toBuilder()
            .setAction(ReservationAction.RESERVATION_ACTION_RELEASE)
            .build(),
        observer);

    assertThat(Status.fromThrowable(observer.error()).getCode())
        .isEqualTo(Status.Code.INVALID_ARGUMENT);
    verifyNoInteractions(application);
  }

  @DisplayName("v2 reserve rejects malformed event metadata before persistence")
  @Test
  void reserveRejectsMalformedEventMetadata() {
    final TestStreamObserver<AccountLifecycleEvent> observer = new TestStreamObserver<>();
    final ReservationCommand malformed =
        validRequest()
            .toBuilder()
            .setMetadata(
                validRequest().getMetadata().toBuilder().setEventId("not-a-uuid").build())
            .build();

    service.reserve(malformed, observer);

    assertThat(observer.error()).isNotNull();
    assertThat(Status.fromThrowable(observer.error()).getCode())
        .isEqualTo(Status.Code.INVALID_ARGUMENT);
    verifyNoInteractions(application);
  }

  @DisplayName("v2 reserve requires an explicit business trading day")
  @Test
  void reserveRejectsMissingTradingDay() {
    final TestStreamObserver<AccountLifecycleEvent> observer = new TestStreamObserver<>();

    service.reserve(validRequest().toBuilder().clearTradingDay().build(), observer);

    assertThat(Status.fromThrowable(observer.error()).getCode())
        .isEqualTo(Status.Code.INVALID_ARGUMENT);
    assertThat(Status.fromThrowable(observer.error()).getDescription())
        .isEqualTo("trading_day.iso_date must not be blank");
    verifyNoInteractions(application);
  }

  @DisplayName("v2 reserve reports Account invariant failures as failed precondition")
  @Test
  void reserveReportsInvariantFailureAsFailedPrecondition() {
    final ReservationService failingService =
        mock(ReservationService.class);
    when(failingService.reserve(any(ReserveOperation.class)))
        .thenThrow(new ReservationInvariantException("optimistic version conflict"));
    final GrpcReservationService grpcService =
        new GrpcReservationService(failingService);
    final TestStreamObserver<AccountLifecycleEvent> observer = new TestStreamObserver<>();

    grpcService.reserve(validRequest(), observer);

    assertThat(Status.fromThrowable(observer.error()).getCode())
        .isEqualTo(Status.Code.FAILED_PRECONDITION);
    assertThat(Status.fromThrowable(observer.error()).getDescription())
        .isEqualTo("account reservation invariant failed");
  }

  @DisplayName("v2 reserve reports unexpected state failures as internal errors")
  @Test
  void reserveReportsUnexpectedStateAsInternal() {
    final ReservationService failingService =
        mock(ReservationService.class);
    when(failingService.reserve(any(ReserveOperation.class)))
        .thenThrow(new IllegalStateException("unexpected state"));
    final GrpcReservationService grpcService =
        new GrpcReservationService(failingService);
    final TestStreamObserver<AccountLifecycleEvent> observer = new TestStreamObserver<>();

    grpcService.reserve(validRequest(), observer);

    assertThat(Status.fromThrowable(observer.error()).getCode()).isEqualTo(Status.Code.INTERNAL);
    assertThat(Status.fromThrowable(observer.error()).getDescription())
        .isEqualTo("failed to persist reservation");
  }

  @DisplayName("an application-side invalid argument is not evidence of an invalid request")
  @Test
  void reserveDoesNotClassifyApplicationFailureAsInvalidRequest() {
    when(application.reserve(any(ReserveOperation.class)))
        .thenThrow(new IllegalArgumentException("private post-validation failure"));
    final TestStreamObserver<AccountLifecycleEvent> observer = new TestStreamObserver<>();

    service.reserve(validRequest(), observer);

    assertThat(Status.fromThrowable(observer.error()).getCode()).isEqualTo(Status.Code.INTERNAL);
    assertThat(Status.fromThrowable(observer.error()).getDescription())
        .isEqualTo("failed to persist reservation");
    assertThat(Status.fromThrowable(observer.error()).getDescription())
        .doesNotContain("private post-validation failure");
  }

  private ReservationCommand validRequest() {
    return ReservationCommand.newBuilder()
        .setMetadata(
            EventMetadata.newBuilder()
                .setEventId("01971cbe-0f5a-7c69-9d6c-8e7f6a5b4c3f")
                .setCreatedAtUnixMs(100L)
                .setSourceService("risk-service")
                .setCorrelationId(COMMAND_ID)
                .build())
        .setCommandId(ORDER_ID)
        .setOrderId(ORDER_ID)
        .setAccountId(ACCOUNT_ID)
        .setAction(ReservationAction.RESERVATION_ACTION_RESERVE)
        .setInstrument(VenueInstrument.newBuilder().setSymbol("2330").setVenueMic("XTAI"))
        .setSide(Side.SIDE_BUY)
        .setQuantityShares(10)
        .setLimitPriceUnits(1_012_500)
        .setNotionalUnits(10_125_000)
        .setTradingDay("2026-08-27")
        .build();
  }
}
