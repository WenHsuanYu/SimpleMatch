package com.simplematch.accountservice.reservation;

import com.simplematch.accountservice.authority.AccountAuthorityLifecycleWriter;
import com.simplematch.accountservice.authority.AccountAuthorityReader;
import com.simplematch.accountservice.authority.AccountId;
import com.simplematch.accountservice.authority.AccountLimit;
import com.simplematch.accountservice.authority.AccountLimitLedger;
import com.simplematch.accountservice.authority.AccountPosition;
import com.simplematch.accountservice.authority.AccountPositionInventory;
import com.simplematch.accountservice.authority.AccountReservation;
import com.simplematch.accountservice.authority.OrderSide;
import com.simplematch.accountservice.authority.ReservationStatus;
import com.simplematch.accountservice.config.AccountServiceProperties;
import java.math.BigDecimal;
import java.time.Clock;
import java.time.LocalDate;
import java.util.List;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/** Owns account reservation, release, fill, and authoritative balance transactions. */
@Service
public class ReservationService {
  private final AccountAuthorityReader authorityReader;
  private final AccountAuthorityLifecycleWriter authorityWriter;
  private final AccountAuthorityTransitions transitions;
  private final Clock clock;
  private final AccountServiceProperties properties;

  /** Creates the Account reservation service. */
  public ReservationService(
      AccountAuthorityReader authorityReader,
      AccountAuthorityLifecycleWriter authorityWriter,
      Clock clock,
      AccountServiceProperties properties) {
    this.authorityReader = authorityReader;
    this.authorityWriter = authorityWriter;
    this.transitions = new AccountAuthorityTransitions(authorityReader, authorityWriter);
    this.clock = clock;
    this.properties = properties;
  }

  /** Reserves cash or available long position and emits a durable lifecycle event. */
  @Transactional(timeoutString = "${simplematch.account-service.transaction-timeout-seconds:8}")
  public ReservationRecord reserve(ReserveOperation operation) {
    authorityWriter.claimReservationRequest(operation.requestId(), clock.millis());
    final AccountReservation existing =
        authorityReader.findReservationByRequestId(operation.requestId()).orElse(null);
    if (existing != null) {
      return replay(existing, operation);
    }
    if (!properties.tradingDay().equals(operation.tradingDay())) {
      throw new ReservationInvariantException(
          "reservation trading day "
              + operation.tradingDay()
              + " does not match configured session trading day "
              + properties.tradingDay());
    }

    final long now = clock.millis();
    final BigDecimal limitPrice = operation.limitPrice();
    if (limitPrice == null) {
      return persistRejected(
          operation,
          new AccountReservation.RejectionReason(
              "LIMIT_PRICE_REQUIRED", "a limit price is required for reservation"),
          now);
    }
    final BigDecimal notional = BigDecimal.valueOf(operation.quantity()).multiply(limitPrice);

    if (!transitions.reserve(operation, notional, now)) {
      final boolean buy = operation.side() == OrderSide.BUY;
      return persistRejected(
          operation,
          new AccountReservation.RejectionReason(
              buy ? "INSUFFICIENT_AVAILABLE_NOTIONAL" : "INSUFFICIENT_AVAILABLE_POSITION",
              buy
                  ? "available account notional is insufficient"
                  : "available long position is insufficient"),
          now);
    }

    final AccountReservation reservation = AccountReservation.accepted(operation, notional, now);
    authorityWriter.insertReservation(reservation);
    return ReservationRecord.from(reservation);
  }

  /**
   * Idempotently initializes approved daily buy limits for {@code tradingDay} from each account's
   * latest strictly-prior approved limit when account state is safe (#383).
   *
   * @return number of accounts whose daily buy limit was newly initialized
   */
  @Transactional(timeoutString = "${simplematch.account-service.transaction-timeout-seconds:8}")
  public int initializeTradingDayLimits(LocalDate tradingDay) {
    if (authorityReader.hasUnsafeAccountState(tradingDay)) {
      return 0;
    }
    final long now = clock.millis();
    int initialized = 0;
    for (AccountLimit prior : authorityReader.findLatestPriorLimitsMissingForDay(tradingDay)) {
      final AccountLimit created =
          AccountLimit.provisioned(
              prior.accountIdentity(), tradingDay, prior.limitTotalNotional(), now);
      if (authorityWriter.insertLimitIfAbsent(created)) {
        initialized++;
      }
    }
    return initialized;
  }

  /** Returns the active trading-day account limit. */
  @Transactional(readOnly = true)
  public AccountLimit getLimits(String accountId) {
    return authorityReader
        .findLimit(AccountId.parse(accountId), properties.tradingDay())
        .orElseThrow(() -> new IllegalArgumentException("account limit is not provisioned"));
  }

  /** Returns authoritative positions for one account. */
  @Transactional(readOnly = true)
  public List<AccountPosition> getPositions(String accountId) {
    return authorityReader.findPositions(AccountId.parse(accountId));
  }

  /** Releases remaining authority inside the caller's Matching Event transaction. */
  @Transactional(propagation = Propagation.MANDATORY)
  ReservationRecord release(ReleaseReservationOperation operation) {
    final ReservationIdentity identity = operation.reservation();
    final AccountReservation reservation =
        authorityReader
            .findReservationForUpdate(identity.requestId().wireValue())
            .orElseThrow(() -> new IllegalArgumentException("reservation not found"));
    if (!reservation.requestId().equals(identity.requestId().wireValue())
        || !reservation.orderId().equals(identity.orderId().wireValue())) {
      throw new IllegalArgumentException("reservation identity does not match request");
    }
    if (reservation.status() == ReservationStatus.RESERVATION_STATUS_RELEASED
        || reservation.status() == ReservationStatus.RESERVATION_STATUS_REJECTED
        || reservation.remainingQuantity() == 0) {
      return ReservationRecord.from(reservation);
    }
    final long now = clock.millis();
    transitions.releaseCancelledAuthority(reservation, now);
    final AccountReservation changed = reservation.release(operation.reason(), now);
    authorityWriter.updateReservation(changed, reservation.version());
    return ReservationRecord.from(changed);
  }

  /** Applies one fill inside the caller's deduplicated Matching Event transaction. */
  @Transactional(propagation = Propagation.MANDATORY)
  ReservationRecord applyFill(ApplyFillOperation operation) {
    final ReservationIdentity identity = operation.reservation();
    final ExecutionFill fill = operation.fill();
    final AccountReservation reservation =
        authorityReader
            .findReservationForUpdate(identity.requestId().wireValue())
            .orElseThrow(() -> new IllegalArgumentException("reservation not found"));
    if (!reservation.requestId().equals(identity.requestId().wireValue())
        || !reservation.orderId().equals(identity.orderId().wireValue())) {
      throw new IllegalArgumentException("reservation identity does not match fill");
    }
    final long now = clock.millis();
    final AccountReservation changed = reservation.applyFill(fill, now);
    final BigDecimal releasedNotional =
        reservation.reservedNotional().subtract(changed.reservedNotional());
    transitions.applyFilledAuthority(reservation, fill, releasedNotional, now);
    authorityWriter.updateReservation(changed, reservation.version());
    return ReservationRecord.from(changed);
  }

  /** Provisions or idempotently updates an account-wide daily cash limit. */
  @Transactional(timeoutString = "${simplematch.account-service.transaction-timeout-seconds:8}")
  public AccountLimit provisionLimit(
      String accountId, LocalDate tradingDay, BigDecimal totalNotional) {
    final AccountId id = AccountId.parse(accountId);
    final long now = clock.millis();
    AccountLimit existing = authorityReader.findLimitForUpdate(id, tradingDay).orElse(null);
    if (existing == null) {
      final AccountLimit created = AccountLimit.provisioned(id, tradingDay, totalNotional, now);
      if (authorityWriter.insertLimitIfAbsent(created)) {
        return created;
      }
      existing =
          authorityReader
              .findLimitForUpdate(id, tradingDay)
              .orElseThrow(
                  () -> new ReservationInvariantException("account limit disappeared after conflict"));
    }
    if (existing.limitTotalNotional().compareTo(totalNotional) == 0) {
      return existing;
    }
    final BigDecimal committed = existing.reservedNotional().add(existing.utilizedNotional());
    final BigDecimal nextAvailable = totalNotional.subtract(committed);
    if (nextAvailable.signum() < 0) {
      throw new ReservationInvariantException(
          "limit total notional cannot be less than reserved plus utilized notional");
    }
    final AccountLimit updated =
        existing.withLedger(
            new AccountLimitLedger(
                totalNotional,
                existing.reservedNotional(),
                existing.utilizedNotional(),
                nextAvailable),
            existing.revision().next(now));
    authorityWriter.updateLimit(updated, existing.version());
    return updated;
  }

  /** Provisions an empty position row for controlled administration. */
  @Transactional(timeoutString = "${simplematch.account-service.transaction-timeout-seconds:8}")
  public AccountPosition provisionPosition(String accountId, String symbol) {
    return provisionPosition(accountId, symbol, 0L);
  }

  /** Provisions or idempotently updates an account's long position inventory. */
  @Transactional(timeoutString = "${simplematch.account-service.transaction-timeout-seconds:8}")
  public AccountPosition provisionPosition(String accountId, String symbol, long longQuantity) {
    final AccountId id = AccountId.parse(accountId);
    final long now = clock.millis();
    AccountPosition existing = authorityReader.findPositionForUpdate(id, symbol).orElse(null);
    if (existing == null) {
      final AccountPosition created = AccountPosition.provisioned(id, symbol, longQuantity, now);
      if (authorityWriter.insertPositionIfAbsent(created)) {
        return created;
      }
      existing =
          authorityReader
              .findPositionForUpdate(id, symbol)
              .orElseThrow(
                  () ->
                      new ReservationInvariantException(
                          "account position disappeared after conflict"));
    }
    if (existing.longQuantity() == longQuantity) {
      return existing;
    }
    if (longQuantity < existing.reservedLongQuantity()) {
      throw new ReservationInvariantException(
          "long quantity cannot be less than reserved long quantity");
    }
    final AccountPosition updated =
        existing.withInventory(
            new AccountPositionInventory(
                longQuantity,
                existing.shortQuantity(),
                existing.reservedLongQuantity(),
                existing.reservedShortQuantity()),
            existing.revision().next(now));
    authorityWriter.updatePosition(updated, existing.version());
    return updated;
  }

  private ReservationRecord persistRejected(
      ReserveOperation operation, AccountReservation.RejectionReason reason, long now) {
    final AccountReservation rejected = AccountReservation.rejected(operation, reason, now);
    authorityWriter.insertReservation(rejected);
    return ReservationRecord.from(rejected);
  }

  private ReservationRecord replay(AccountReservation existing, ReserveOperation operation) {
    if (!existing.hasEquivalentRequestFacts(operation)) {
      throw new ReservationRequestConflictException(operation.requestId());
    }
    return ReservationRecord.from(existing);
  }

}
