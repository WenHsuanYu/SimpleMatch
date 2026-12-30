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
import java.math.BigDecimal;
import java.time.LocalDate;

/** Applies authoritative balance changes within the reservation transaction. */
final class AccountAuthorityTransitions {
  private final AccountAuthorityReader authorityReader;
  private final AccountAuthorityLifecycleWriter authorityWriter;

  AccountAuthorityTransitions(
      AccountAuthorityReader authorityReader,
      AccountAuthorityLifecycleWriter authorityWriter) {
    this.authorityReader = authorityReader;
    this.authorityWriter = authorityWriter;
  }

  boolean reserve(ReserveOperation operation, BigDecimal notional, long now) {
    if (authorityReader.hasUnresolvedCrossDayReservations(
        operation.accountIdentity(), operation.tradingDay())) {
      throw new ReservationInvariantException(
          "unresolved prior-day reservation prevents trading-day reservation");
    }
    if (authorityReader.hasNewerDayReservation(
        operation.accountIdentity(), operation.tradingDay())) {
      throw new ReservationInvariantException(
          "stale prior trading-day reservation refused after newer trading-day activity");
    }
    if (operation.side() == OrderSide.BUY) {
      final AccountLimit limit =
          resolveOrInitializeLimitForUpdate(
              operation.accountIdentity(), operation.tradingDay(), now);
      if (limit == null || limit.availableNotional().compareTo(notional) < 0) {
        return false;
      }
      final AccountLimit changed =
          limit.withLedger(
              new AccountLimitLedger(
                  limit.limitTotalNotional(),
                  limit.reservedNotional().add(notional),
                  limit.utilizedNotional(),
                  limit.availableNotional().subtract(notional)),
              limit.revision().next(now));
      authorityWriter.updateLimit(changed, limit.version());
      return true;
    }
    final AccountPosition position =
        authorityReader
            .findPositionForUpdate(operation.accountIdentity(), operation.symbol())
            .orElse(null);
    if (position == null
        || position.longQuantity() - position.reservedLongQuantity() < operation.quantity()) {
      return false;
    }
    final AccountPosition changed =
        position.withInventory(
            new AccountPositionInventory(
                position.longQuantity(),
                position.shortQuantity(),
                Math.addExact(position.reservedLongQuantity(), operation.quantity()),
                position.reservedShortQuantity()),
            position.revision().next(now));
    authorityWriter.updatePosition(changed, position.version());
    return true;
  }

  void releaseCancelledAuthority(AccountReservation reservation, long now) {
    if (reservation.side() == OrderSide.BUY) {
      final AccountLimit limit =
          authorityReader
              .findLimitForUpdate(reservation.accountIdentity(), reservation.tradingDay())
              .orElseThrow(
                  () ->
                      new ReservationInvariantException("account limit is not provisioned"));
      final BigDecimal nextReserved =
          limit.reservedNotional().subtract(reservation.reservedNotional());
      if (nextReserved.signum() < 0) {
        throw new ReservationInvariantException(
            "account limit reserved notional would become negative on release");
      }
      final AccountLimit changed =
          limit.withLedger(
              new AccountLimitLedger(
                  limit.limitTotalNotional(),
                  nextReserved,
                  limit.utilizedNotional(),
                  limit.availableNotional().add(reservation.reservedNotional())),
              limit.revision().next(now));
      authorityWriter.updateLimit(changed, limit.version());
      return;
    }
    final AccountPosition position =
        authorityReader
            .findPositionForUpdate(reservation.accountIdentity(), reservation.symbol())
            .orElseThrow(
                () -> new ReservationInvariantException("position is not provisioned"));
    final long released = reservation.remainingQuantity();
    if (position.reservedLongQuantity() < released) {
      throw new ReservationInvariantException(
          "position reserved long quantity is insufficient for release");
    }
    final AccountPosition changed =
        position.withInventory(
            new AccountPositionInventory(
                position.longQuantity(),
                position.shortQuantity(),
                position.reservedLongQuantity() - released,
                position.reservedShortQuantity()),
            position.revision().next(now));
    authorityWriter.updatePosition(changed, position.version());
  }

  void applyFilledAuthority(
      AccountReservation reservation, ExecutionFill fill, BigDecimal releasedNotional, long now) {
    if (reservation.side() == OrderSide.BUY) {
      final AccountLimit limit =
          authorityReader
              .findLimitForUpdate(reservation.accountIdentity(), reservation.tradingDay())
              .orElseThrow(
                  () ->
                      new ReservationInvariantException("account limit is not provisioned"));
      final BigDecimal nextReserved = limit.reservedNotional().subtract(releasedNotional);
      if (nextReserved.signum() < 0) {
        throw new ReservationInvariantException(
            "account limit reserved notional would become negative on fill");
      }
      final AccountLimit changed =
          limit.withLedger(
              new AccountLimitLedger(
                  limit.limitTotalNotional(),
                  nextReserved,
                  limit.utilizedNotional().add(fill.notional()),
                  limit.availableNotional().add(releasedNotional).subtract(fill.notional())),
              limit.revision().next(now));
      authorityWriter.updateLimit(changed, limit.version());
      final AccountPosition position =
          authorityReader
              .findPositionForUpdate(reservation.accountIdentity(), reservation.symbol())
              .orElseThrow(
                  () -> new ReservationInvariantException("position is not provisioned"));
      final AccountPosition changedPosition =
          position.withInventory(
              new AccountPositionInventory(
                  Math.addExact(position.longQuantity(), fill.quantity().value()),
                  position.shortQuantity(),
                  position.reservedLongQuantity(),
                  position.reservedShortQuantity()),
              position.revision().next(now));
      authorityWriter.updatePosition(changedPosition, position.version());
      return;
    }
    final AccountPosition position =
        authorityReader
            .findPositionForUpdate(reservation.accountIdentity(), reservation.symbol())
            .orElseThrow(
                () -> new ReservationInvariantException("position is not provisioned"));
    final long released = fill.quantity().value();
    if (position.reservedLongQuantity() < released || position.longQuantity() < released) {
      throw new ReservationInvariantException(
          "position quantity is insufficient for fill");
    }
    final AccountPosition changed =
        position.withInventory(
            new AccountPositionInventory(
                position.longQuantity() - released,
                position.shortQuantity(),
                position.reservedLongQuantity() - released,
                position.reservedShortQuantity()),
            position.revision().next(now));
    authorityWriter.updatePosition(changed, position.version());
  }

  /**
   * Locks today's limit row or initializes it once from the latest strictly prior approved limit
   * (never from prior available notional, future dates, or a synthetic default).
   */
  private AccountLimit resolveOrInitializeLimitForUpdate(
      AccountId accountId, LocalDate tradingDay, long now) {
    final AccountLimit current =
        authorityReader.findLimitForUpdate(accountId, tradingDay).orElse(null);
    if (current != null) {
      return current;
    }
    final AccountLimit prior =
        authorityReader.findLatestPriorLimit(accountId, tradingDay).orElse(null);
    if (prior == null) {
      return null;
    }
    if (authorityReader.hasReservedPositionQuantity(accountId)) {
      throw new ReservationInvariantException(
          "lingering reserved position quantity prevents new trading-day limit initialization");
    }
    final AccountLimit created =
        AccountLimit.provisioned(accountId, tradingDay, prior.limitTotalNotional(), now);
    authorityWriter.insertLimitIfAbsent(created);
    return authorityReader
        .findLimitForUpdate(accountId, tradingDay)
        .orElseThrow(
            () ->
                new ReservationInvariantException(
                    "initialized daily account limit disappeared before locking"));
  }
}
