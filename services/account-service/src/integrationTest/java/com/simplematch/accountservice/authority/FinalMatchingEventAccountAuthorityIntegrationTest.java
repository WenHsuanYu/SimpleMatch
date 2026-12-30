package com.simplematch.accountservice.authority;

import com.simplematch.accountservice.AccountTestConstants;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.accountservice.kafka.AccountMatchingTestSource;
import com.simplematch.accountservice.matching.MatchingEventCommand;
import com.simplematch.accountservice.matching.MatchingEventHandler;
import com.simplematch.accountservice.matching.MatchingEventOutcome;
import com.simplematch.accountservice.reservation.ReservationService;
import com.simplematch.accountservice.reservation.ReservationServiceTransactionTest;
import com.simplematch.accountservice.reservation.ReservationInvariantException;
import com.simplematch.accountservice.reservation.ExecutionFill;
import com.simplematch.accountservice.reservation.MatchingEventService;
import com.simplematch.accountservice.reservation.MatchingAccountEffect;
import com.simplematch.accountservice.reservation.ReleaseReservationOperation;
import com.simplematch.accountservice.reservation.ReservationIdentity;
import com.simplematch.accountservice.reservation.ReservationRecord;
import com.simplematch.accountservice.reservation.ReservationRequestIdentity;
import com.simplematch.accountservice.reservation.ReservationTerms;
import com.simplematch.accountservice.reservation.ReserveOperation;
import com.simplematch.accountservice.store.JdbcMatchingEventInbox;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.accountservice.authority.OrderSide;
import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.TestConstructor;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;
import org.springframework.test.jdbc.JdbcTestUtils;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/** Verifies final Matching effects through the real Account Authority application Interface. */
@SpringJUnitConfig(ReservationServiceTransactionTest.TestConfiguration.class)
@TestConstructor(autowireMode = TestConstructor.AutowireMode.ALL)
class FinalMatchingEventAccountAuthorityIntegrationTest {
  private static final Clock CLOCK =
      Clock.fixed(Instant.parse("2026-07-28T01:00:00Z"), ZoneOffset.UTC);
  private static final LocalDate TRADING_DAY = AccountTestConstants.TRADING_DAY;
  private static final String BUYER_ACCOUNT_ID = "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c13";
  private static final String SELLER_ACCOUNT_ID = "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c14";

  private final JdbcTemplate jdbcTemplate;
  private final JdbcClient jdbcClient;
  private final AccountAuthorityReader authorityReader;
  private final ReservationService reservationService;
  private final MatchingEventHandler handler;
  private final TransactionTemplate transactions;
  private AccountMatchingTestSource matchingSource;

  FinalMatchingEventAccountAuthorityIntegrationTest(
      JdbcTemplate jdbcTemplate,
      AccountAuthorityReader authorityReader,
      ReservationService reservationService,
      PlatformTransactionManager transactionManager) {
    this.jdbcTemplate = jdbcTemplate;
    this.jdbcClient = JdbcClient.create(jdbcTemplate);
    this.authorityReader = authorityReader;
    this.reservationService = reservationService;
    this.transactions = new TransactionTemplate(transactionManager);
    this.handler =
        new MatchingEventService(
            new JdbcMatchingEventInbox(
                jdbcTemplate, transactions, MatchingTopologyProfile.FIVE_PARTITIONS),
            authorityReader, reservationService,
            CLOCK);
  }

  @BeforeEach
  void reset() throws Exception {
    JdbcTestUtils.deleteFromTables(
        jdbcTemplate,
        "account_service.matching_event_consumer_quarantines",
        "account_service.matching_event_consumer_progress",
        "account_service.matching_event_inbox",
        "account_service.reservation_request_locks",
        "account_service.outbox",
        "account_service.account_reservations",
        "account_service.account_positions",
        "account_service.account_limits");

    provision(BUYER_ACCOUNT_ID, 0L);
    provision(SELLER_ACCOUNT_ID, 100L);
    matchingSource = new AccountMatchingTestSource(
        new JdbcMatchingEventInbox(
            jdbcTemplate, transactions, MatchingTopologyProfile.FIVE_PARTITIONS)::pinAndLoadPartitions);
  }

  @AfterEach
  void closeMatchingSource() {
    if (matchingSource != null) {
      matchingSource.close();
    }
  }

  @Test
  void makerAndTakerFillsThenIocTerminalReleaseOnlyUnusedBuyerAuthority() throws Exception {
    final ReservationRecord seller = reserve(SELLER_ACCOUNT_ID, OrderSide.SELL, "10", "100");
    final ReservationRecord buyer = reserve(BUYER_ACCOUNT_ID, OrderSide.BUY, "10", "100");

    final var trade = command(1, 11, List.of(
        fill(seller, "4", "99", MatchingAccountEffect.ResultingState.PARTIALLY_FILLED),
        fill(buyer, "4", "99", MatchingAccountEffect.ResultingState.PARTIALLY_FILLED)));
    jdbcClient
        .sql("DELETE FROM account_service.account_positions WHERE account_id = :accountId")
        .param("accountId", UUID.fromString(BUYER_ACCOUNT_ID))
        .update();
    final var cursor = matchingSource.cursor();
    final var position = cursor.positionFor(matchingSource.consumer(),
        matchingSource.read(trade.eventId().bytes(), trade.payloadFingerprint().bytes()));
    assertThatThrownBy(
        () -> transactions.execute(ignored -> handler.applyVerified(trade, position)))
        .isInstanceOf(ReservationInvariantException.class)
        .hasMessageContaining("position is not provisioned");
    assertReservation(seller.orderId(), ReservationStatus.RESERVATION_STATUS_ACCEPTED, "0", "10");
    assertReservation(buyer.orderId(), ReservationStatus.RESERVATION_STATUS_ACCEPTED, "0", "10");
    assertThat(count("outbox")).isEqualTo(5);
    assertThat(count("matching_event_inbox")).isZero();
    assertThat(
            JdbcTestUtils.countRowsInTableWhere(
                jdbcTemplate,
                "account_service.matching_event_consumer_progress",
                "last_processed_offset >= 0"))
        .isZero();
    assertBuyerLimit("1000", "0", "9000");
    assertSellerPosition(100L, 10L);
    reservationService.provisionPosition(BUYER_ACCOUNT_ID, "2330");
    assertThat(transactions.<MatchingEventOutcome>execute(
        ignored -> handler.applyVerified(trade, position)))
        .isEqualTo(MatchingEventOutcome.APPLIED);
    cursor.acknowledged(position);

    assertReservation(seller.orderId(), ReservationStatus.RESERVATION_STATUS_ACCEPTED, "4", "6");
    assertReservation(buyer.orderId(), ReservationStatus.RESERVATION_STATUS_ACCEPTED, "4", "6");
    assertThat(apply(trade)).isEqualTo(MatchingEventOutcome.DUPLICATE);
    assertReservation(seller.orderId(), ReservationStatus.RESERVATION_STATUS_ACCEPTED, "4", "6");
    assertReservation(buyer.orderId(), ReservationStatus.RESERVATION_STATUS_ACCEPTED, "4", "6");
    assertThat(count("outbox")).isEqualTo(8);
    assertThat(count("matching_event_inbox")).isOne();
    assertBuyerLimit("600", "396", "9004");
    assertSellerPosition(96L, 6L);
    assertThat(reservationService.getPositions(BUYER_ACCOUNT_ID).getFirst().longQuantity())
        .isEqualTo(4);

    final MatchingEventCommand iocRemainder =
        command(2, 12, List.of(terminal(buyer, "IOC_REMAINDER")));
    assertThat(apply(iocRemainder)).isEqualTo(MatchingEventOutcome.APPLIED);

    assertReservation(buyer.orderId(), ReservationStatus.RESERVATION_STATUS_RELEASED, "4", "0");
    assertReservation(seller.orderId(), ReservationStatus.RESERVATION_STATUS_ACCEPTED, "4", "6");
    assertThat(reservationService.getLimits(BUYER_ACCOUNT_ID).reservedNotional())
        .isEqualByComparingTo("0");

    final int outboxCountBeforeReplay = count("outbox");
    assertThat(apply(iocRemainder)).isEqualTo(MatchingEventOutcome.DUPLICATE);
    assertThat(count("outbox")).isEqualTo(outboxCountBeforeReplay);
  }

  @Test
  void fokTerminalReleaseReturnsEntireReservationWithoutCreatingFillAuthority() throws Exception {
    final ReservationRecord buyer = reserve(BUYER_ACCOUNT_ID, OrderSide.BUY, "3", "100");

    assertThat(apply(
        command(3, 13, List.of(terminal(buyer, "FOK_NOT_FILLED")))))
        .isEqualTo(MatchingEventOutcome.APPLIED);

    assertReservation(buyer.orderId(), ReservationStatus.RESERVATION_STATUS_RELEASED, "0", "0");
    assertThat(reservationService.getLimits(BUYER_ACCOUNT_ID).utilizedNotional())
        .isEqualByComparingTo("0");
  }

  private MatchingAccountEffect.Fill fill(
      ReservationRecord reservation,
      String quantity,
      String price,
      MatchingAccountEffect.ResultingState resultingState) {
    return new MatchingAccountEffect.Fill(
        new OrderId(reservation.orderId()),
        AccountId.parse(reservation.accountId()),
        new ReservationTerms.InstrumentSymbol(reservation.symbol()),
        new ExecutionFill.FillQuantity(Long.parseLong(quantity)),
        new ExecutionFill.FillPrice(new BigDecimal(price)),
        resultingState);
  }

  private MatchingAccountEffect.Terminal terminal(
      ReservationRecord reservation, String reason) {
    return new MatchingAccountEffect.Terminal(
        new OrderId(reservation.orderId()),
        AccountId.parse(reservation.accountId()),
        new ReservationTerms.InstrumentSymbol(reservation.symbol()),
        new ReleaseReservationOperation.ReleaseReason(reason));
  }

  private MatchingEventCommand command(
      int eventIdentityByte, int fingerprintByte, List<MatchingAccountEffect> effects) {
    return new MatchingEventCommand(
        new MatchingEventCommand.EventId(bytes(20, eventIdentityByte)),
        new MatchingEventCommand.PayloadFingerprint(bytes(32, fingerprintByte)),
        effects);
  }

  private MatchingEventOutcome apply(
      MatchingEventCommand command) throws Exception {
    final var record = matchingSource.read(command.eventId().bytes(),
        command.payloadFingerprint().bytes());
    final var position = matchingSource.cursor().positionFor(matchingSource.consumer(), record);
    final var outcome = transactions.execute(ignored -> handler.applyVerified(command, position));
    matchingSource.cursor().acknowledged(position);
    return outcome;
  }

  private void provision(String accountId, long longQuantity) {
    reservationService.provisionLimit(accountId, TRADING_DAY, new BigDecimal("10000"));
    reservationService.provisionPosition(accountId, "2330", longQuantity);
  }

  private ReservationRecord reserve(String accountId, OrderSide side, String quantity, String price) {
    final String orderId = UUID.randomUUID().toString();
    return reservationService.reserve(
        new ReserveOperation(
            new ReservationRequestIdentity(
                new RequestId(orderId),
                new OrderId(orderId),
                new ReservationRequestIdentity.AccountId(accountId)),
            new ReservationTerms(
                new ReservationTerms.InstrumentSymbol("2330"),
                new ReservationTerms.VenueMic("XTAI"),
                side,
                new ReservationTerms.ReservationQuantity(Long.parseLong(quantity)),
                new ReservationTerms.LimitPrice(new BigDecimal(price))),
            TRADING_DAY));
  }

  private void assertReservation(
      String orderId, ReservationStatus status, String filledQuantity, String remainingQuantity) {
    final var persisted = authorityReader.findReservationByOrderId(orderId).orElseThrow();
    assertThat(persisted.status()).isEqualTo(status);
    assertThat(persisted.filledQuantity()).isEqualTo(Long.parseLong(filledQuantity));
    assertThat(persisted.remainingQuantity()).isEqualTo(Long.parseLong(remainingQuantity));
  }

  private int count(String table) {
    return JdbcTestUtils.countRowsInTable(jdbcTemplate, "account_service." + table);
  }

  private void assertBuyerLimit(String reserved, String utilized, String available) {
    final var limit = reservationService.getLimits(BUYER_ACCOUNT_ID);
    assertThat(limit.reservedNotional()).isEqualByComparingTo(reserved);
    assertThat(limit.utilizedNotional()).isEqualByComparingTo(utilized);
    assertThat(limit.availableNotional()).isEqualByComparingTo(available);
  }

  private void assertSellerPosition(long sellerLong, long sellerReserved) {
    final var seller = reservationService.getPositions(SELLER_ACCOUNT_ID).getFirst();
    assertThat(seller.longQuantity()).isEqualTo(sellerLong);
    assertThat(seller.reservedLongQuantity()).isEqualTo(sellerReserved);
  }

  private static byte[] bytes(int length, int value) {
    final byte[] result = new byte[length];
    Arrays.fill(result, (byte) value);
    return result;
  }
}
