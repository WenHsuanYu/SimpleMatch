package com.simplematch.accountservice.authority;

import java.time.LocalDate;
import java.util.List;
import java.util.Optional;

/** Reads authoritative account state, including rows that a caller has locked for mutation. */
public interface AccountAuthorityReader {
  /** Locks the account limit row for one trading day. */
  Optional<AccountLimit> findLimitForUpdate(AccountId accountId, LocalDate tradingDay);

  /** Reads the account limit without taking a mutation lock. */
  Optional<AccountLimit> findLimit(AccountId accountId, LocalDate tradingDay);

  /**
   * Finds the most recent approved daily limit strictly before {@code tradingDay} (never same-day
   * or future dates) for automatic new-day ledger initialization (#383).
   */
  Optional<AccountLimit> findLatestPriorLimit(AccountId accountId, LocalDate tradingDay);

  /**
   * Returns each account's latest strictly-prior approved limit when that account does not yet
   * have a ledger row for {@code tradingDay}.
   */
  List<AccountLimit> findLatestPriorLimitsMissingForDay(LocalDate tradingDay);

  /**
   * Returns whether the account has any unresolved {@code RESERVATION_STATUS_ACCEPTED} reservation
   * belonging to a trading day other than {@code tradingDay}.
   */
  boolean hasUnresolvedCrossDayReservations(AccountId accountId, LocalDate tradingDay);

  /** Returns whether the account already has any reservation on a strictly later trading day. */
  boolean hasNewerDayReservation(AccountId accountId, LocalDate tradingDay);

  /** Returns whether the account currently has any positive reserved position quantity. */
  boolean hasReservedPositionQuantity(AccountId accountId);

  /**
   * Returns whether any account has unresolved prior-day reservations or orphaned reserved
   * position quantities that must block Gateway {@code OPEN} (#386).
   */
  boolean hasUnsafeAccountState(LocalDate activeTradingDay);

  /** Locks one position row for mutation. */
  Optional<AccountPosition> findPositionForUpdate(AccountId accountId, String symbol);

  /** Lists positions for one account. */
  List<AccountPosition> findPositions(AccountId accountId);

  /** Finds an existing reservation by request id. */
  Optional<AccountReservation> findReservationByRequestId(String requestId);

  /** Finds an existing reservation by its owning order id. */
  Optional<AccountReservation> findReservationByOrderId(String orderId);

  /** Locks an existing reservation by its request id (primary key). */
  Optional<AccountReservation> findReservationForUpdate(String requestId);
}
