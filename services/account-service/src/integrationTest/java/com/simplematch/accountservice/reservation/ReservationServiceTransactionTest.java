package com.simplematch.accountservice.reservation;

import com.simplematch.accountservice.authority.RequestId;
import com.simplematch.accountservice.authority.OrderId;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.InvalidProtocolBufferException;
import com.simplematch.accountservice.authority.AccountAuthorityLifecycleWriter;
import com.simplematch.accountservice.authority.AccountAuthorityReader;
import com.simplematch.accountservice.authority.AccountLifecycleEventEncoder;
import com.simplematch.accountservice.authority.AccountLifecycleOutbox;
import com.simplematch.accountservice.outbox.ProtobufAccountLifecycleEventEncoder;
import com.simplematch.accountservice.AccountTestConstants;
import com.simplematch.accountservice.authority.AccountId;
import com.simplematch.accountservice.authority.AccountLimit;
import com.simplematch.accountservice.authority.AccountOutboxRepository;
import com.simplematch.accountservice.authority.ReservationStatus;
import com.simplematch.accountservice.config.AccountServiceProperties;
import com.simplematch.accountservice.store.JdbcAccountAuthorityLifecycleWriter;
import com.simplematch.accountservice.store.JdbcAccountAuthorityReader;
import com.simplematch.accountservice.store.JdbcAccountOutboxRepository;
import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.accountservice.authority.OrderSide;
import com.simplematch.proto.v1.account.AccountCapacitySnapshot;
import com.simplematch.proto.v1.account.AccountLifecycleEvent;
import com.simplematch.proto.v1.account.AccountLifecycleState;
import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.test.context.TestConstructor;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;
import org.springframework.test.jdbc.JdbcTestUtils;
import org.springframework.transaction.IllegalTransactionStateException;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.support.TransactionTemplate;

/** Integration tests for the account authority's atomic reserve and lifecycle seam. */
@SpringJUnitConfig(ReservationServiceTransactionTest.TestConfiguration.class)
@TestConstructor(autowireMode = TestConstructor.AutowireMode.ALL)
public class ReservationServiceTransactionTest {
  private static final Clock CLOCK =
      Clock.fixed(Instant.parse("2026-07-28T01:00:00Z"), ZoneOffset.UTC);
  private static final LocalDate TRADING_DAY = AccountTestConstants.TRADING_DAY;
  private static final String ACCOUNT_ID = AccountTestConstants.ACCOUNT_ID;
  private static final AccountId ACCOUNT_IDENTITY = AccountId.parse(ACCOUNT_ID);
  private final JdbcTemplate jdbcTemplate;
  private final JdbcClient jdbcClient;
  private final AccountAuthorityReader authorityReader;
  private final AccountAuthorityLifecycleWriter authorityWriter;
  private final ReservationService service;
  private final FailingOutboxRepository outboxRepository;
  private final TransactionTemplate transactions;

  ReservationServiceTransactionTest(
      JdbcTemplate jdbcTemplate,
      ReservationService service,
      FailingOutboxRepository outboxRepository,
      PlatformTransactionManager transactionManager) {
    this.jdbcTemplate = jdbcTemplate;
    this.jdbcClient = JdbcClient.create(jdbcTemplate);
    this.authorityReader = new JdbcAccountAuthorityReader(jdbcTemplate);
    this.authorityWriter =
        new JdbcAccountAuthorityLifecycleWriter(
            jdbcTemplate, outboxRepository, new ProtobufAccountLifecycleEventEncoder());
    this.service = service;
    this.outboxRepository = outboxRepository;
    this.transactions = new TransactionTemplate(transactionManager);
  }

  @BeforeEach
  void reset() {
    outboxRepository.clearFailure();
    JdbcTestUtils.deleteFromTables(
        jdbcTemplate,
        "account_service.reservation_request_locks",
        "account_service.outbox",
        "account_service.account_reservations",
        "account_service.account_positions",
        "account_service.account_limits");
    service.provisionLimit(ACCOUNT_ID, TRADING_DAY, new BigDecimal("10000"));
    service.provisionPosition(ACCOUNT_ID, "2330", 100L);
  }

  @DisplayName("outbox failure rolls back reservation and account-authority mutations")
  @Test
  void rollsBackReserveWhenOutboxFails() {
    outboxRepository.failInserts();

    assertThatThrownBy(() -> service.reserve(operation(OrderSide.BUY, "10", "100")))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("account lifecycle outbox is unavailable");
    assertThat(JdbcTestUtils.countRowsInTable(jdbcTemplate, "account_service.account_reservations"))
        .isZero();
    assertThat(JdbcTestUtils.countRowsInTable(jdbcTemplate, "account_service.outbox"))
        .isEqualTo(1);
    assertThat(service.getLimits(ACCOUNT_ID).availableNotional()).isEqualByComparingTo("10000");
  }

  @DisplayName("buy reserve atomically consumes available cash and emits lifecycle outbox")
  @Test
  void reservesCashAndEmitsEvent() throws InvalidProtocolBufferException {
    assertCapacitySnapshots("10000.0000");
    final ReservationRecord reservation = service.reserve(operation(OrderSide.BUY, "10", "100"));

    assertThat(reservation.status()).isEqualTo(ReservationStatus.RESERVATION_STATUS_ACCEPTED);
    assertThat(reservation.reservedNotional()).isEqualByComparingTo("1000");
    assertThat(service.getLimits(ACCOUNT_ID).availableNotional()).isEqualByComparingTo("9000");
    assertThat(JdbcTestUtils.countRowsInTable(jdbcTemplate, "account_service.outbox"))
        .isEqualTo(3);
    assertThat(
            jdbcClient
                .sql("SELECT DISTINCT topic FROM account_service.outbox")
                .query(String.class)
                .single())
        .isEqualTo("account.lifecycle");
    assertThat(
            jdbcClient
                .sql("SELECT DISTINCT message_key FROM account_service.outbox")
                .query(String.class)
                .single())
        .isEqualTo(reservation.accountId());
    assertThat(
            jdbcClient
                .sql("SELECT DISTINCT payload_type FROM account_service.outbox")
                .query(String.class)
                .single())
        .isEqualTo(AccountLifecycleEvent.getDescriptor().getFullName());
    final AccountLifecycleEvent event =
        AccountLifecycleEvent.parseFrom(
            jdbcClient
                .sql(
                    "SELECT payload FROM account_service.outbox "
                        + "WHERE aggregate_type = 'account_reservation'")
                .query(byte[].class)
                .single());
    assertThat(event.getOrderId()).isEqualTo(reservation.orderId());
    assertThat(event.getAccountId()).isEqualTo(reservation.accountId());
    assertThat(event.getState())
        .isEqualTo(AccountLifecycleState.ACCOUNT_LIFECYCLE_STATE_RESERVED);
    assertCapacitySnapshots("10000.0000", "9000.0000");
  }

  @DisplayName("insufficient cash persists a stable rejection without consuming account authority")
  @Test
  void rejectsWithoutPartialBalanceMutation() {
    final ReservationRecord reservation = service.reserve(operation(OrderSide.BUY, "101", "100"));

    assertThat(reservation.status()).isEqualTo(ReservationStatus.RESERVATION_STATUS_REJECTED);
    assertThat(service.getLimits(ACCOUNT_ID).availableNotional()).isEqualByComparingTo("10000");
    assertThat(JdbcTestUtils.countRowsInTable(jdbcTemplate, "account_service.outbox"))
        .isEqualTo(2);
    final var persisted =
        authorityReader.findReservationByRequestId(reservation.requestId()).orElseThrow();
    assertThat(persisted.remainingQuantity()).isEqualTo(101L);
    assertThat(persisted.reservedNotional()).isEqualByComparingTo("0");
    assertThat(persisted.filledQuantity()).isZero();
  }

  @DisplayName("rejected reservations cannot accept execution fills")
  @Test
  void rejectsFillForRejectedReservation() {
    final ReservationRecord reservation = service.reserve(operation(OrderSide.BUY, "101", "100"));
    final ApplyFillOperation fill =
        new ApplyFillOperation(
            new ReservationIdentity(
                new RequestId(reservation.requestId()),
                new OrderId(reservation.orderId())),
            new ExecutionFill(
                new ExecutionFill.FillQuantity(1),
                new ExecutionFill.FillPrice(new BigDecimal("99"))));

    assertThatThrownBy(() -> transactions.execute(ignored -> service.applyFill(fill)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("reservation is not active");
    assertThat(service.getLimits(ACCOUNT_ID).availableNotional()).isEqualByComparingTo("10000");
    assertThat(
            authorityReader
                .findReservationByRequestId(reservation.requestId())
                .orElseThrow()
                .status())
        .isEqualTo(ReservationStatus.RESERVATION_STATUS_REJECTED);
    assertThat(JdbcTestUtils.countRowsInTable(jdbcTemplate, "account_service.outbox"))
        .isEqualTo(2);
  }

  @DisplayName("sell reserve consumes available long position and replays duplicate request")
  @Test
  void reservesPositionAndDeduplicatesRequest() throws InvalidProtocolBufferException {
    final ReserveOperation operation = operation(OrderSide.SELL, "10", "100");

    final ReservationRecord first = service.reserve(operation);
    final ReservationRecord duplicate = service.reserve(operation);

    assertThat(duplicate.requestId()).isEqualTo(first.requestId());
    assertThat(duplicate.status()).isEqualTo(first.status());
    assertThat(service.getPositions(ACCOUNT_ID))
        .singleElement()
        .satisfies(position -> assertThat(position.reservedLongQuantity()).isEqualTo(10L));
    assertThat(JdbcTestUtils.countRowsInTable(jdbcTemplate, "account_service.account_reservations"))
        .isEqualTo(1);
    assertCapacitySnapshots("10000.0000");
  }

  @DisplayName("reusing a request id with different facts is a conflict")
  @Test
  void rejectsConflictingRequestReplay() {
    final ReserveOperation first = operation(OrderSide.BUY, "10", "100");
    service.reserve(first);
    final ReserveOperation conflicting =
        new ReserveOperation(
            new ReservationRequestIdentity(
                first.identity().requestId(),
                first.identity().orderId(),
                first.identity().accountId()),
            new ReservationTerms(
                new ReservationTerms.InstrumentSymbol("2330"),
                new ReservationTerms.VenueMic("XTAI"),
                OrderSide.BUY,
                new ReservationTerms.ReservationQuantity(11),
                new ReservationTerms.LimitPrice(new BigDecimal("100"))),
            TRADING_DAY);

    assertThatThrownBy(() -> service.reserve(conflicting))
        .isInstanceOf(ReservationRequestConflictException.class)
        .hasMessageContaining(first.requestId());
  }

  @DisplayName("complete fill requires an existing transaction and consumes reserved cash")
  @Test
  void releasesCashOnCompleteFill() {
    final ReservationRecord reservation = service.reserve(operation(OrderSide.BUY, "10", "100"));

    final ApplyFillOperation fill =
        new ApplyFillOperation(
            new ReservationIdentity(
                new RequestId(reservation.requestId()),
                new OrderId(reservation.orderId())),
            new ExecutionFill(
                new ExecutionFill.FillQuantity(10),
                new ExecutionFill.FillPrice(new BigDecimal("99"))));

    assertThatThrownBy(() -> service.applyFill(fill))
        .isInstanceOf(IllegalTransactionStateException.class);
    final ReservationRecord applied = transactions.execute(ignored -> service.applyFill(fill));

    assertThat(applied.status()).isEqualTo(ReservationStatus.RESERVATION_STATUS_APPLIED);
    assertThat(
            authorityReader
                .findReservationByRequestId(reservation.requestId())
                .orElseThrow()
                .reservedNotional())
        .isEqualByComparingTo("0");
    assertThat(service.getLimits(ACCOUNT_ID).utilizedNotional()).isEqualByComparingTo("990");
  }

  @DisplayName("partial buy fill returns price improvement and keeps remaining authority")
  @Test
  void partialBuyFillReturnsPriceImprovement() throws InvalidProtocolBufferException {
    final ReservationRecord reservation = service.reserve(operation(OrderSide.BUY, "10", "100"));
    final ApplyFillOperation fill =
        new ApplyFillOperation(
            new ReservationIdentity(
                new RequestId(reservation.requestId()),
                new OrderId(reservation.orderId())),
            new ExecutionFill(
                new ExecutionFill.FillQuantity(4),
                new ExecutionFill.FillPrice(new BigDecimal("99"))));

    final ReservationRecord applied = transactions.execute(ignored -> service.applyFill(fill));
    final AccountLimit limitAfterFill = service.getLimits(ACCOUNT_ID);

    assertThat(applied.status()).isEqualTo(ReservationStatus.RESERVATION_STATUS_ACCEPTED);
    assertThat(applied.reservedNotional()).isEqualByComparingTo("600");
    assertThat(limitAfterFill.reservedNotional()).isEqualByComparingTo("600");
    assertThat(limitAfterFill.utilizedNotional()).isEqualByComparingTo("396");
    assertThat(limitAfterFill.availableNotional()).isEqualByComparingTo("9004");
    assertCapacitySnapshots("10000.0000", "9000.0000", "9004.0000");
  }

  @DisplayName("release after partial fill returns only the remaining authority")
  @Test
  void releasesOnlyRemainingAuthorityAfterPartialFill() throws InvalidProtocolBufferException {
    final ReservationRecord reservation = service.reserve(operation(OrderSide.BUY, "10", "100"));
    final ReservationIdentity identity =
        new ReservationIdentity(
            new RequestId(reservation.requestId()),
            new OrderId(reservation.orderId()));
    transactions.execute(ignored -> service.applyFill(
        new ApplyFillOperation(
            identity,
            new ExecutionFill(
                new ExecutionFill.FillQuantity(4),
                new ExecutionFill.FillPrice(new BigDecimal("99"))))));

    final ReservationRecord released =
        transactions.execute(ignored -> service.release(
            new ReleaseReservationOperation(
                identity, new ReleaseReservationOperation.ReleaseReason("IOC_REMAINDER"))));

    assertThat(released.status()).isEqualTo(ReservationStatus.RESERVATION_STATUS_RELEASED);
    final var persisted =
        authorityReader.findReservationByRequestId(reservation.requestId()).orElseThrow();
    assertThat(persisted.remainingQuantity()).isZero();
    assertThat(persisted.filledQuantity()).isEqualTo(4L);
    assertThat(persisted.reservedNotional()).isEqualByComparingTo("0");
    assertThat(service.getLimits(ACCOUNT_ID).reservedNotional()).isEqualByComparingTo("0");
    assertThat(service.getLimits(ACCOUNT_ID).utilizedNotional()).isEqualByComparingTo("396");
    assertThat(service.getLimits(ACCOUNT_ID).availableNotional()).isEqualByComparingTo("9604");
    assertThat(JdbcTestUtils.countRowsInTable(jdbcTemplate, "account_service.outbox"))
        .isEqualTo(7);
    assertCapacitySnapshots("10000.0000", "9000.0000", "9004.0000", "9604.0000");
  }

  @DisplayName("release returns remaining authority and is idempotent")
  @Test
  void releasesRemainingCashOnce() {
    final ReservationRecord reservation = service.reserve(operation(OrderSide.BUY, "10", "100"));

    final ReleaseReservationOperation release =
        new ReleaseReservationOperation(
            new ReservationIdentity(
                new RequestId(reservation.requestId()),
                new OrderId(reservation.orderId())),
            new ReleaseReservationOperation.ReleaseReason("IOC_REMAINDER"));

    final ReservationRecord released = transactions.execute(ignored -> service.release(release));
    final ReservationRecord duplicate = transactions.execute(ignored -> service.release(release));

    assertThat(released.status()).isEqualTo(ReservationStatus.RESERVATION_STATUS_RELEASED);
    assertThat(duplicate.status()).isEqualTo(ReservationStatus.RESERVATION_STATUS_RELEASED);
    assertThat(service.getLimits(ACCOUNT_ID).availableNotional()).isEqualByComparingTo("10000");
  }

  @DisplayName("historical reservations release authority on their persisted trading day")
  @Test
  void releasesHistoricalReservationOnItsTradingDay() {
    final LocalDate historicalDay = LocalDate.of(2026, 7, 27);
    final ReservationService historicalService = serviceFor(historicalDay);
    service.provisionLimit(ACCOUNT_ID, historicalDay, new BigDecimal("10000"));
    final ReservationRecord reservation =
        transactions.execute(
            ignored ->
                historicalService.reserve(operation(OrderSide.BUY, "10", "100", historicalDay)));
    final ReservationIdentity identity =
        new ReservationIdentity(
            new RequestId(reservation.requestId()),
            new OrderId(reservation.orderId()));

    transactions.execute(ignored -> service.release(
        new ReleaseReservationOperation(
            identity, new ReleaseReservationOperation.ReleaseReason("IOC_REMAINDER"))));

    assertThat(authorityReader.findLimit(ACCOUNT_IDENTITY, historicalDay).orElseThrow()
            .availableNotional())
        .isEqualByComparingTo("10000");
    assertThat(
            authorityReader
                .findReservationByRequestId(reservation.requestId())
                .orElseThrow()
                .tradingDay())
        .isEqualTo(historicalDay);
  }

  @DisplayName("concurrent reservations cannot overspend the same cash limit")
  @Test
  void serializesConcurrentCashReservations()
      throws InterruptedException, ExecutionException, TimeoutException {
    final ExecutorService executor = Executors.newFixedThreadPool(2);
    final var ready = new CountDownLatch(2);
    final var start = new CountDownLatch(1);
    try {
      final Future<ReservationRecord> first =
          executor.submit(() -> {
            ready.countDown();
            start.await();
            return service.reserve(operation(OrderSide.BUY, "100", "100"));
          });
      final Future<ReservationRecord> second =
          executor.submit(() -> {
            ready.countDown();
            start.await();
            return service.reserve(operation(OrderSide.BUY, "100", "100"));
          });
      assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
      start.countDown();

      final ReservationStatus firstStatus = first.get(5, TimeUnit.SECONDS).status();
      final ReservationStatus secondStatus = second.get(5, TimeUnit.SECONDS).status();

      assertThat(java.util.Set.of(firstStatus, secondStatus))
          .containsExactlyInAnyOrder(
              ReservationStatus.RESERVATION_STATUS_ACCEPTED,
              ReservationStatus.RESERVATION_STATUS_REJECTED);
      assertThat(service.getLimits(ACCOUNT_ID).availableNotional()).isEqualByComparingTo("0");
    } finally {
      executor.shutdownNow();
    }
  }

  @DisplayName("auto-initializes next trading day buy limit from latest prior approved amount")
  @Test
  void autoInitializesNextDayBuyLimitConcurrentlyAndRefusesUnresolvedPriorDayReservation()
      throws Exception {
    final LocalDate nextDay = TRADING_DAY.plusDays(1);
    final LocalDate futureDay = TRADING_DAY.plusDays(5);
    final ReservationService nextDayService = serviceFor(nextDay);
    // Future-dated limit must never be selected for nextDay.
    service.provisionLimit(ACCOUNT_ID, futureDay, new BigDecimal("99999"));

    // Day-1 reservation still ACCEPTED must block Day-2 reservation (fail closed).
    final ReservationRecord day1Accepted = service.reserve(operation(OrderSide.BUY, "60", "100"));
    assertThat(day1Accepted.status()).isEqualTo(ReservationStatus.RESERVATION_STATUS_ACCEPTED);
    assertThatThrownBy(
            () ->
                transactions.executeWithoutResult(
                    status -> nextDayService.reserve(operation(OrderSide.BUY, "40", "100", nextDay))))
        .isInstanceOf(ReservationInvariantException.class)
        .hasMessageContaining("unresolved prior-day reservation");

    // Fill Day-1 reservation so Day-1 has utilized=6000, available=4000, and 0 unresolved.
    transactions.executeWithoutResult(
        status ->
            service.applyFill(
                new ApplyFillOperation(
                    new ReservationIdentity(
                        new RequestId(day1Accepted.requestId()),
                        new OrderId(day1Accepted.orderId())),
                    new ExecutionFill(
                        new ExecutionFill.FillQuantity(60L),
                        new ExecutionFill.FillPrice(new BigDecimal("100"))))));
    assertThat(service.getLimits(ACCOUNT_ID).availableNotional()).isEqualByComparingTo("4000");

    // Two concurrent Day-2 buy orders (6000 each against Day-1 approved 10000) serialize cleanly:
    // Day-2 starts at full approved 10000 (not Day-1 available 4000, not futureDay 99999), so
    // exactly one succeeds (reserved=6000, available=4000) and one is rejected.
    final ExecutorService executor = Executors.newFixedThreadPool(2);
    final CountDownLatch ready = new CountDownLatch(2);
    final CountDownLatch start = new CountDownLatch(1);
    try {
      final Future<ReservationRecord> first =
          executor.submit(() -> {
            ready.countDown();
            start.await();
            return transactions.execute(
                ignored -> nextDayService.reserve(operation(OrderSide.BUY, "60", "100", nextDay)));
          });
      final Future<ReservationRecord> second =
          executor.submit(() -> {
            ready.countDown();
            start.await();
            return transactions.execute(
                ignored -> nextDayService.reserve(operation(OrderSide.BUY, "60", "100", nextDay)));
          });
      assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
      start.countDown();

      assertThat(java.util.Set.of(
              first.get(5, TimeUnit.SECONDS).status(),
              second.get(5, TimeUnit.SECONDS).status()))
          .containsExactlyInAnyOrder(
              ReservationStatus.RESERVATION_STATUS_ACCEPTED,
              ReservationStatus.RESERVATION_STATUS_REJECTED);
      final AccountLimit nextDayLimit =
          authorityReader.findLimit(ACCOUNT_IDENTITY, nextDay).orElseThrow();
      assertThat(nextDayLimit.limitTotalNotional()).isEqualByComparingTo("10000");
      assertThat(nextDayLimit.availableNotional()).isEqualByComparingTo("4000");
      // Day-1 ledger and carried position (+60 bought on Day 1) remain intact.
      assertThat(service.getPositions(ACCOUNT_ID))
          .singleElement()
          .satisfies(position -> assertThat(position.longQuantity()).isEqualTo(160L));
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void initializesNewDayLimitsEagerlyRefusesStalePriorDayAndReportsUnsafeAccountState() {
    final LocalDate dayTwo = TRADING_DAY.plusDays(1);

    // Unresolved Day-1 reservation marks Day-2 state unsafe and skips eager Day-2 limit init.
    final var dayOneReservation =
        service.reserve(operation(OrderSide.BUY, "10", "100", TRADING_DAY));
    assertThat(dayOneReservation.status()).isEqualTo(ReservationStatus.RESERVATION_STATUS_ACCEPTED);
    assertThat(authorityReader.hasUnsafeAccountState(dayTwo)).isTrue();
    assertThat(service.initializeTradingDayLimits(dayTwo)).isZero();

    // Release Day-1 reservation: Day-2 state becomes safe and eager init publishes full limit.
    transactions.executeWithoutResult(
        status ->
            service.release(
                new ReleaseReservationOperation(
                    new ReservationIdentity(
                        new RequestId(dayOneReservation.requestId()),
                        new OrderId(dayOneReservation.orderId())),
                    new ReleaseReservationOperation.ReleaseReason("DAY_CLOSE"))));
    assertThat(authorityReader.hasUnsafeAccountState(dayTwo)).isFalse();
    assertThat(service.initializeTradingDayLimits(dayTwo)).isEqualTo(1);
    assertThat(service.initializeTradingDayLimits(dayTwo)).isZero();

    final AccountLimit dayTwoLimit =
        authorityReader.findLimit(ACCOUNT_IDENTITY, dayTwo).orElseThrow();
    assertThat(dayTwoLimit.limitTotalNotional()).isEqualByComparingTo("10000");
    assertThat(dayTwoLimit.availableNotional()).isEqualByComparingTo("10000");
    assertThat(dayTwoLimit.reservedNotional()).isEqualByComparingTo("0");
    assertThat(dayTwoLimit.utilizedNotional()).isEqualByComparingTo("0");

    // Configured Day-2 service refuses stale Day-1 commands even before Day-2 activity occurs.
    final var dayTwoConfiguredService = serviceFor(dayTwo);
    assertThatThrownBy(
            () ->
                transactions.executeWithoutResult(
                    status ->
                        dayTwoConfiguredService.reserve(
                            operation(OrderSide.BUY, "1", "100", TRADING_DAY))))
        .isInstanceOf(ReservationInvariantException.class)
        .hasMessageContaining("does not match configured session trading day");

    // Once Day 2 has any reservation, even a Day-1-configured service refuses stale Day-1 work.
    final var dayTwoReservation =
        transactions.execute(
            ignored -> dayTwoConfiguredService.reserve(operation(OrderSide.BUY, "1", "100", dayTwo)));
    assertThat(dayTwoReservation.status()).isEqualTo(ReservationStatus.RESERVATION_STATUS_ACCEPTED);
    transactions.executeWithoutResult(
        status ->
            dayTwoConfiguredService.release(
                new ReleaseReservationOperation(
                    new ReservationIdentity(
                        new RequestId(dayTwoReservation.requestId()),
                        new OrderId(dayTwoReservation.orderId())),
                    new ReleaseReservationOperation.ReleaseReason("CANCEL"))));
    assertThatThrownBy(() -> service.reserve(operation(OrderSide.BUY, "1", "100", TRADING_DAY)))
        .isInstanceOf(ReservationInvariantException.class)
        .hasMessageContaining("stale prior trading-day");

    // Orphaned reserved_long_qty without an active Day-2 reservation marks account state unsafe.
    jdbcClient
        .sql(
            "UPDATE account_service.account_positions "
                + "SET reserved_long_qty = 100 WHERE symbol = :symbol")
        .param("symbol", "2330")
        .update();
    assertThat(authorityReader.hasUnsafeAccountState(dayTwo)).isTrue();
  }

  private void assertCapacitySnapshots(String... expectedAvailable)
      throws InvalidProtocolBufferException {
    final var snapshots = new ArrayList<AccountCapacitySnapshot>();
    for (byte[] payload :
        jdbcClient
            .sql(
                "SELECT payload FROM account_service.outbox "
                    + "WHERE aggregate_type = 'account_limit'")
            .query(byte[].class)
            .list()) {
      final var event = AccountLifecycleEvent.parseFrom(payload);
      assertThat(event.getAccountId()).isEqualTo(ACCOUNT_ID);
      assertThat(event.hasCapacity()).isTrue();
      assertThat(event.getOrderId()).isEmpty();
      assertThat(event.getCapacity().getTradingDay())
          .isEqualTo(TRADING_DAY.toString());
      snapshots.add(event.getCapacity());
    }
    snapshots.sort(Comparator.comparingLong(AccountCapacitySnapshot::getRevision));
    assertThat(snapshots).extracting(AccountCapacitySnapshot::getAvailableNotional)
        .containsExactly(expectedAvailable);
    for (int revision = 0; revision < snapshots.size(); revision++) {
      assertThat(snapshots.get(revision).getRevision()).isEqualTo(revision);
      assertThat(snapshots.get(revision).getApprovedNotional()).isEqualTo("10000.0000");
    }
  }

  private ReservationService serviceFor(LocalDate tradingDay) {
    return new ReservationService(
        authorityReader, authorityWriter, CLOCK, new AccountServiceProperties(8, 2, tradingDay));
  }

  private ReserveOperation operation(OrderSide side, String quantity, String price) {
    return operation(
        side,
        quantity,
        price,
        CLOCK.instant().atZone(java.time.ZoneId.of("Asia/Taipei")).toLocalDate());
  }

  private ReserveOperation operation(
      OrderSide side, String quantity, String price, LocalDate tradingDay) {
    final String orderId = UUID.randomUUID().toString();
    return new ReserveOperation(
        new ReservationRequestIdentity(
            new RequestId(orderId),
            new OrderId(orderId),
            new ReservationRequestIdentity.AccountId(ACCOUNT_ID)),
        new ReservationTerms(
            new ReservationTerms.InstrumentSymbol("2330"),
            new ReservationTerms.VenueMic("XTAI"),
            side,
            new ReservationTerms.ReservationQuantity(Long.parseLong(quantity)),
            new ReservationTerms.LimitPrice(new BigDecimal(price))),
        tradingDay);
  }

  /** Shares the real Account transaction configuration across the authority scenarios. */
  @Configuration(proxyBeanMethods = false)
  @EnableTransactionManagement(proxyTargetClass = true)
  public static class TestConfiguration {
    @Bean
    DriverManagerDataSource dataSource() {
      final DriverManagerDataSource dataSource = PostgresTestDatabase.create("account-service");
      Flyway.configure()
          .dataSource(dataSource)
          .schemas("account_service")
        .defaultSchema("account_service")
        .locations("classpath:db/migration/account-service")
          .load()
          .migrate();
      return dataSource;
    }

    @Bean
    JdbcTemplate jdbcTemplate(DriverManagerDataSource dataSource) {
      return new JdbcTemplate(dataSource);
    }

    @Bean
    PlatformTransactionManager transactionManager(DriverManagerDataSource dataSource) {
      return new DataSourceTransactionManager(dataSource);
    }

    @Bean
    Clock clock() {
      return CLOCK;
    }

    @Bean
    AccountAuthorityReader authorityReader(JdbcTemplate jdbcTemplate) {
      return new JdbcAccountAuthorityReader(jdbcTemplate);
    }

    @Bean
    AccountLifecycleEventEncoder eventEncoder() {
      return new ProtobufAccountLifecycleEventEncoder();
    }

    @Bean
    AccountAuthorityLifecycleWriter authorityLifecycleWriter(
        JdbcTemplate jdbcTemplate,
        AccountOutboxRepository outbox,
        AccountLifecycleEventEncoder eventEncoder) {
      return new JdbcAccountAuthorityLifecycleWriter(jdbcTemplate, outbox, eventEncoder);
    }

    @Bean
    FailingOutboxRepository outboxRepository(JdbcTemplate jdbcTemplate) {
      return new FailingOutboxRepository(jdbcTemplate);
    }

    @Bean
    ReservationService reservationService(
        AccountAuthorityReader authorityReader,
        AccountAuthorityLifecycleWriter authorityLifecycleWriter,
        Clock clock) {
      return new ReservationService(
          authorityReader,
          authorityLifecycleWriter,
          clock,
          new AccountServiceProperties(8, 2, TRADING_DAY));
    }

  }

  static final class FailingOutboxRepository implements AccountOutboxRepository {
    private final JdbcAccountOutboxRepository delegate;
    private boolean failInserts;

    FailingOutboxRepository(JdbcTemplate jdbcTemplate) {
      delegate = new JdbcAccountOutboxRepository(jdbcTemplate);
    }

    @Override
    public void insert(AccountLifecycleOutbox event) {
      if (failInserts) {
        throw new IllegalStateException("account lifecycle outbox is unavailable");
      }
      delegate.insert(event);
    }

    void failInserts() {
      failInserts = true;
    }

    void clearFailure() {
      failInserts = false;
    }
  }
}
