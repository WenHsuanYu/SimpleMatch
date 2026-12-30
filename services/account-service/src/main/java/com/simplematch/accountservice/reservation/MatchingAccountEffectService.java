package com.simplematch.accountservice.reservation;

import com.simplematch.accountservice.authority.RequestId;
import com.simplematch.accountservice.authority.OrderId;
import com.simplematch.accountservice.authority.AccountAuthorityReader;
import com.simplematch.accountservice.authority.AccountId;
import com.simplematch.accountservice.authority.AccountReservation;
import com.simplematch.accountservice.authority.ReservationStatus;
import lombok.RequiredArgsConstructor;

/** Applies typed final Matching Event effects inside the caller-owned Account transaction. */
@RequiredArgsConstructor
final class MatchingAccountEffectService
    implements MatchingExecutionHandler {
  private final AccountAuthorityReader authorityReader;
  private final ReservationService reservationService;

  /** Applies one final-event effect and verifies Matching's resulting-state fact for fills. */
  @Override
  public ReservationRecord apply(MatchingAccountEffect effect) {
    final AccountReservation reservation =
        findReservation(effect.orderId(), effect.accountId(), effect.symbol());
    final ReservationIdentity identity = reservationIdentity(reservation);
    return switch (effect) {
      case MatchingAccountEffect.Fill fill -> applyFill(identity, fill);
      case MatchingAccountEffect.Terminal terminal -> applyTerminal(identity, terminal);
    };
  }

  private AccountReservation findReservation(
      OrderId orderId,
      AccountId accountId,
      ReservationTerms.InstrumentSymbol symbol) {
    final AccountReservation reservation =
        authorityReader
            .findReservationByOrderId(orderId.wireValue())
            .orElseThrow(() -> new IllegalArgumentException("reservation not found for order"));
    if (!reservation.accountIdentity().equals(accountId)
        || !reservation.terms().symbol().equals(symbol)) {
      throw new IllegalArgumentException(
          "Matching Account identity or instrument symbol differs from the stored reservation.");
    }
    return reservation;
  }

  private ReservationIdentity reservationIdentity(AccountReservation reservation) {
    return new ReservationIdentity(
        new RequestId(reservation.requestId()),
        new OrderId(reservation.orderId()));
  }

  private ReservationRecord applyFill(
      ReservationIdentity identity, MatchingAccountEffect.Fill fill) {
    final ReservationRecord record =
        reservationService.applyFill(
            new ApplyFillOperation(
                identity,
                new ExecutionFill(fill.quantity(), fill.price())));
    return requireResultingState(record, fill.resultingState());
  }

  private ReservationRecord applyTerminal(
      ReservationIdentity identity, MatchingAccountEffect.Terminal terminal) {
    return reservationService.release(
        new ReleaseReservationOperation(identity, terminal.reason()));
  }

  private ReservationRecord requireResultingState(
      ReservationRecord record, MatchingAccountEffect.ResultingState state) {
    final ReservationStatus expected =
        switch (state) {
          case PARTIALLY_FILLED -> ReservationStatus.RESERVATION_STATUS_ACCEPTED;
          case FILLED -> ReservationStatus.RESERVATION_STATUS_APPLIED;
        };
    if (record.status() != expected) {
      throw new IllegalStateException(
          "Matching resulting state differs from the stored Account reservation status.");
    }
    return record;
  }
}
