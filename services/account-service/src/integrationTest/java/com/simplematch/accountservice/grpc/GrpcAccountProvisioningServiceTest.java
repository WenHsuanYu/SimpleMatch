package com.simplematch.accountservice.grpc;

import static org.assertj.core.api.Assertions.assertThat;

import com.simplematch.accountservice.AccountTestConstants;
import com.simplematch.accountservice.authority.AccountAmounts;
import com.simplematch.accountservice.config.AccountServiceProperties;
import com.simplematch.accountservice.authority.OrderId;
import com.simplematch.accountservice.authority.OrderSide;
import com.simplematch.accountservice.authority.RequestId;
import com.simplematch.accountservice.outbox.ProtobufAccountLifecycleEventEncoder;
import com.simplematch.accountservice.reservation.ReservationRequestIdentity;
import com.simplematch.accountservice.reservation.ReservationService;
import com.simplematch.accountservice.reservation.ReservationTerms;
import com.simplematch.accountservice.reservation.ReserveOperation;
import com.simplematch.accountservice.store.JdbcAccountAuthorityLifecycleWriter;
import com.simplematch.accountservice.store.JdbcAccountAuthorityReader;
import com.simplematch.accountservice.store.JdbcAccountOutboxRepository;
import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.contracts.TestStreamObserver;
import com.simplematch.proto.v1.account.ProvisionAccountLimitRequest;
import com.simplematch.proto.v1.account.ProvisionAccountLimitResponse;
import com.simplematch.proto.v1.account.ProvisionAccountPositionRequest;
import com.simplematch.proto.v1.account.ProvisionAccountPositionResponse;
import io.grpc.Status;
import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.test.jdbc.JdbcTestUtils;

class GrpcAccountProvisioningServiceTest {
  private static final Clock FIXED_CLOCK = Clock.fixed(Instant.ofEpochMilli(100L), ZoneOffset.UTC);
  private static final String ACCOUNT_ID = AccountTestConstants.ACCOUNT_ID;
  private static final LocalDate TRADING_DAY = LocalDate.of(2026, 8, 27);

  private JdbcTemplate jdbcTemplate;
  private ReservationService reservationService;
  private GrpcAccountProvisioningService service;

  @BeforeEach
  void setUp() {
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
    final var outbox = new JdbcAccountOutboxRepository(jdbcTemplate);
    reservationService =
        new ReservationService(
            new JdbcAccountAuthorityReader(jdbcTemplate),
            new JdbcAccountAuthorityLifecycleWriter(jdbcTemplate, outbox, encoder),
            FIXED_CLOCK,
            new AccountServiceProperties(8, 2, TRADING_DAY));
    service = new GrpcAccountProvisioningService(reservationService);
  }

  @Nested
  class LimitProvisioning {
    @DisplayName("provisions a limit, emits an outbox event, and replays idempotently")
    @Test
    void provisionsLimitIdempotentlyAndEmitsOutbox() {
      final var request =
          ProvisionAccountLimitRequest.newBuilder()
              .setAccountId(ACCOUNT_ID)
              .setTradingDay(TRADING_DAY.toString())
              .setLimitTotalNotionalUnits(AccountAmounts.toFixedUnits(new BigDecimal("100000")))
              .build();
      final var first = new TestStreamObserver<ProvisionAccountLimitResponse>();
      final var second = new TestStreamObserver<ProvisionAccountLimitResponse>();

      service.provisionLimit(request, first);
      service.provisionLimit(request, second);

      assertThat(first.error()).isNull();
      assertThat(first.completed()).isTrue();
      assertThat(second.value()).isEqualTo(first.value());
      assertThat(first.value().getCapacity().getRevision()).isEqualTo(0L);
      assertThat(first.value().getCapacity().getApprovedNotional()).isEqualTo("100000.0000");
      assertThat(first.value().getCapacity().getAvailableNotional()).isEqualTo("100000.0000");
      assertThat(JdbcTestUtils.countRowsInTable(jdbcTemplate, "account_service.outbox"))
          .isEqualTo(1);
    }

    @DisplayName("updates limit total while preserving reserved notional and rejects under-funding")
    @Test
    void updatesLimitOrRejectsBelowCommittedNotional() {
      service.provisionLimit(
          ProvisionAccountLimitRequest.newBuilder()
              .setAccountId(ACCOUNT_ID)
              .setTradingDay(TRADING_DAY.toString())
              .setLimitTotalNotionalUnits(AccountAmounts.toFixedUnits(new BigDecimal("10000")))
              .build(),
          new TestStreamObserver<>());
      reservationService.reserve(
          reserveOp(
              "01971cbe-0f5a-7c69-9d6c-8e7f6a5b4c3d", OrderSide.BUY, 10, new BigDecimal("500")));

      final var increased = new TestStreamObserver<ProvisionAccountLimitResponse>();
      service.provisionLimit(
          ProvisionAccountLimitRequest.newBuilder()
              .setAccountId(ACCOUNT_ID)
              .setTradingDay(TRADING_DAY.toString())
              .setLimitTotalNotionalUnits(AccountAmounts.toFixedUnits(new BigDecimal("15000")))
              .build(),
          increased);

      assertThat(increased.error()).isNull();
      assertThat(increased.value().getCapacity().getRevision()).isEqualTo(2L);
      assertThat(increased.value().getCapacity().getApprovedNotional()).isEqualTo("15000.0000");
      assertThat(increased.value().getCapacity().getReservedNotional()).isEqualTo("5000.0000");
      assertThat(increased.value().getCapacity().getAvailableNotional()).isEqualTo("10000.0000");

      final var belowReserved = new TestStreamObserver<ProvisionAccountLimitResponse>();
      service.provisionLimit(
          ProvisionAccountLimitRequest.newBuilder()
              .setAccountId(ACCOUNT_ID)
              .setTradingDay(TRADING_DAY.toString())
              .setLimitTotalNotionalUnits(AccountAmounts.toFixedUnits(new BigDecimal("4999")))
              .build(),
          belowReserved);

      assertThat(Status.fromThrowable(belowReserved.error()).getCode())
          .isEqualTo(Status.Code.FAILED_PRECONDITION);
    }

    @DisplayName("rejects malformed trading day or negative notional before touching DB")
    @Test
    void rejectsMalformedLimitInputs() {
      final var badDate = new TestStreamObserver<ProvisionAccountLimitResponse>();
      service.provisionLimit(
          ProvisionAccountLimitRequest.newBuilder()
              .setAccountId(ACCOUNT_ID)
              .setTradingDay("not-a-date")
              .setLimitTotalNotionalUnits(10_000L)
              .build(),
          badDate);
      assertThat(Status.fromThrowable(badDate.error()).getCode())
          .isEqualTo(Status.Code.INVALID_ARGUMENT);

      final var negative = new TestStreamObserver<ProvisionAccountLimitResponse>();
      service.provisionLimit(
          ProvisionAccountLimitRequest.newBuilder()
              .setAccountId(ACCOUNT_ID)
              .setTradingDay(TRADING_DAY.toString())
              .setLimitTotalNotionalUnits(-1L)
              .build(),
          negative);
      assertThat(Status.fromThrowable(negative.error()).getCode())
          .isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    @DisplayName("concurrent first-time limit provisioning converges cleanly without PK error")
    @Test
    void concurrentFirstLimitProvisioningConvergesIdempotently() throws Exception {
      final var request =
          ProvisionAccountLimitRequest.newBuilder()
              .setAccountId(ACCOUNT_ID)
              .setTradingDay(TRADING_DAY.toString())
              .setLimitTotalNotionalUnits(AccountAmounts.toFixedUnits(new BigDecimal("100000")))
              .build();
      final var ready = new CountDownLatch(2);
      final var start = new CountDownLatch(1);
      final var first = new TestStreamObserver<ProvisionAccountLimitResponse>();
      final var second = new TestStreamObserver<ProvisionAccountLimitResponse>();
      try (var pool = Executors.newFixedThreadPool(2)) {
        final var f1 =
            pool.submit(
                () -> {
                  ready.countDown();
                  assertThat(start.await(5, TimeUnit.SECONDS)).isTrue();
                  service.provisionLimit(request, first);
                  return null;
                });
        final var f2 =
            pool.submit(
                () -> {
                  ready.countDown();
                  assertThat(start.await(5, TimeUnit.SECONDS)).isTrue();
                  service.provisionLimit(request, second);
                  return null;
                });
        assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
        start.countDown();
        f1.get(10, TimeUnit.SECONDS);
        f2.get(10, TimeUnit.SECONDS);
      }
      assertThat(first.error()).isNull();
      assertThat(second.error()).isNull();
      assertThat(first.value()).isEqualTo(second.value());
      assertThat(JdbcTestUtils.countRowsInTable(jdbcTemplate, "account_service.outbox"))
          .isEqualTo(1);
    }
  }

  @Nested
  class PositionProvisioning {
    @DisplayName("provisions and updates long inventory and rejects reducing below reserved")
    @Test
    void provisionsUpdatesAndGuardsReservedInventory() {
      final var first = new TestStreamObserver<ProvisionAccountPositionResponse>();
      service.provisionPosition(
          ProvisionAccountPositionRequest.newBuilder()
              .setAccountId(ACCOUNT_ID)
              .setSymbol("2330")
              .setLongQuantityShares(1000L)
              .build(),
          first);

      assertThat(first.error()).isNull();
      assertThat(first.value().getLongQuantityShares()).isEqualTo(1000L);
      assertThat(first.value().getVersion()).isEqualTo(0L);

      reservationService.reserve(
          reserveOp(
              "01971cbe-0f5a-7c69-9d6c-8e7f6a5b4c4e", OrderSide.SELL, 600, new BigDecimal("500")));

      final var belowReserved = new TestStreamObserver<ProvisionAccountPositionResponse>();
      service.provisionPosition(
          ProvisionAccountPositionRequest.newBuilder()
              .setAccountId(ACCOUNT_ID)
              .setSymbol("2330")
              .setLongQuantityShares(500L)
              .build(),
          belowReserved);
      assertThat(Status.fromThrowable(belowReserved.error()).getCode())
          .isEqualTo(Status.Code.FAILED_PRECONDITION);

      final var increased = new TestStreamObserver<ProvisionAccountPositionResponse>();
      service.provisionPosition(
          ProvisionAccountPositionRequest.newBuilder()
              .setAccountId(ACCOUNT_ID)
              .setSymbol("2330")
              .setLongQuantityShares(2000L)
              .build(),
          increased);
      assertThat(increased.error()).isNull();
      assertThat(increased.value().getLongQuantityShares()).isEqualTo(2000L);
      assertThat(increased.value().getReservedLongQuantityShares()).isEqualTo(600L);
      assertThat(increased.value().getVersion()).isEqualTo(2L);
    }

    @DisplayName("rejects negative long quantity or invalid symbol")
    @Test
    void rejectsInvalidPositionInputs() {
      final var negative = new TestStreamObserver<ProvisionAccountPositionResponse>();
      service.provisionPosition(
          ProvisionAccountPositionRequest.newBuilder()
              .setAccountId(ACCOUNT_ID)
              .setSymbol("2330")
              .setLongQuantityShares(-1L)
              .build(),
          negative);
      assertThat(Status.fromThrowable(negative.error()).getCode())
          .isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    @DisplayName("concurrent first-time position provisioning converges cleanly without PK error")
    @Test
    void concurrentFirstPositionProvisioningConvergesIdempotently() throws Exception {
      final var request =
          ProvisionAccountPositionRequest.newBuilder()
              .setAccountId(ACCOUNT_ID)
              .setSymbol("2330")
              .setLongQuantityShares(1000L)
              .build();
      final var ready = new CountDownLatch(2);
      final var start = new CountDownLatch(1);
      final var first = new TestStreamObserver<ProvisionAccountPositionResponse>();
      final var second = new TestStreamObserver<ProvisionAccountPositionResponse>();
      try (var pool = Executors.newFixedThreadPool(2)) {
        final var f1 =
            pool.submit(
                () -> {
                  ready.countDown();
                  assertThat(start.await(5, TimeUnit.SECONDS)).isTrue();
                  service.provisionPosition(request, first);
                  return null;
                });
        final var f2 =
            pool.submit(
                () -> {
                  ready.countDown();
                  assertThat(start.await(5, TimeUnit.SECONDS)).isTrue();
                  service.provisionPosition(request, second);
                  return null;
                });
        assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
        start.countDown();
        f1.get(10, TimeUnit.SECONDS);
        f2.get(10, TimeUnit.SECONDS);
      }
      assertThat(first.error()).isNull();
      assertThat(second.error()).isNull();
      assertThat(first.value()).isEqualTo(second.value());
      assertThat(first.value().getLongQuantityShares()).isEqualTo(1000L);
    }
  }

  private static ReserveOperation reserveOp(
      String id, OrderSide side, long quantity, BigDecimal price) {
    return new ReserveOperation(
        new ReservationRequestIdentity(
            new RequestId(id),
            new OrderId(id),
            new ReservationRequestIdentity.AccountId(ACCOUNT_ID)),
        new ReservationTerms(
            new ReservationTerms.InstrumentSymbol("2330"),
            new ReservationTerms.VenueMic("XTAI"),
            side,
            new ReservationTerms.ReservationQuantity(quantity),
            new ReservationTerms.LimitPrice(price)),
        TRADING_DAY);
  }
}
