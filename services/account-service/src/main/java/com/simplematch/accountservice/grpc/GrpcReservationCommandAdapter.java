package com.simplematch.accountservice.grpc;

import com.simplematch.accountservice.authority.RequestId;
import com.simplematch.accountservice.authority.OrderId;
import com.simplematch.accountservice.authority.AccountAmounts;
import com.simplematch.accountservice.authority.OrderSide;
import com.simplematch.accountservice.reservation.ReservationRequestIdentity;
import com.simplematch.accountservice.reservation.ReservationTerms;
import com.simplematch.accountservice.reservation.ReserveOperation;
import com.simplematch.contracts.v2.V2ContractValidator;
import com.simplematch.proto.v1.account.ReservationAction;
import com.simplematch.proto.v1.account.ReservationCommand;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.UUID;

/** Converts and validates the typed v2 reservation command at the RPC boundary. */
final class GrpcReservationCommandAdapter {
  private static final V2ContractValidator CONTRACT_VALIDATOR = new V2ContractValidator();

  private GrpcReservationCommandAdapter() {}

  static ReserveOperation toReserveOperation(ReservationCommand request) {
    validateCommand(request);
    return new ReserveOperation(
        toRequestIdentity(request), toReservationTerms(request), toTradingDay(request));
  }

  private static LocalDate toTradingDay(ReservationCommand request) {
    final String isoDate = request.getTradingDay();
    if (isoDate.isBlank()) {
      throw new IllegalArgumentException("trading_day.iso_date must not be blank");
    }
    try {
      return LocalDate.parse(isoDate);
    } catch (DateTimeParseException invalid) {
      throw new IllegalArgumentException("trading_day.iso_date must be a valid ISO date", invalid);
    }
  }

  private static void validateCommand(ReservationCommand request) {
    CONTRACT_VALIDATOR.validate(request.getMetadata());
    if (request.getAction() != ReservationAction.RESERVATION_ACTION_RESERVE) {
      throw new IllegalArgumentException("reservation action must be RESERVE");
    }
  }

  private static ReservationRequestIdentity toRequestIdentity(ReservationCommand request) {
    final String commandId = uuid(request.getCommandId(), "command_id");
    final String orderId = uuid(request.getOrderId(), "order_id");
    final String accountId = uuid(request.getAccountId(), "account_id");
    if (!commandId.equals(orderId)) {
      throw new IllegalArgumentException(
          "command_id must equal order_id for Account Authority");
    }
    return new ReservationRequestIdentity(
        new RequestId(commandId),
        new OrderId(orderId),
        new ReservationRequestIdentity.AccountId(accountId));
  }

  private static ReservationTerms toReservationTerms(ReservationCommand request) {
    validateTerms(request);
    final OrderSide side = switch (request.getSide()) {
      case SIDE_BUY -> OrderSide.BUY;
      case SIDE_SELL -> OrderSide.SELL;
      case SIDE_UNSPECIFIED, UNRECOGNIZED ->
          throw new IllegalArgumentException("side must be BUY or SELL");
    };
    final long quantity = request.getQuantityShares();
    final long priceUnits = request.getLimitPriceUnits();
    return new ReservationTerms(
        new ReservationTerms.InstrumentSymbol(request.getInstrument().getSymbol()),
        new ReservationTerms.VenueMic(request.getInstrument().getVenueMic()),
        side,
        new ReservationTerms.ReservationQuantity(quantity),
        priceUnits == 0
            ? ReservationTerms.LimitPrice.absent()
            : new ReservationTerms.LimitPrice(
                BigDecimal.valueOf(priceUnits, AccountAmounts.TWD_SCALE)));
  }

  private static void validateTerms(ReservationCommand request) {
    if (request.getInstrument().getSymbol().isBlank()) {
      throw new IllegalArgumentException("instrument.symbol must not be blank");
    }
    if (request.getInstrument().getVenueMic().isBlank()) {
      throw new IllegalArgumentException("instrument.venue_mic must not be blank");
    }
    final long quantity = request.getQuantityShares();
    if (quantity <= 0) {
      throw new IllegalArgumentException("quantity.shares must be positive");
    }
    final long priceUnits = request.getLimitPriceUnits();
    if (priceUnits < 0) {
      throw new IllegalArgumentException("limit_price.units must not be negative");
    }
    validateNotional(request, priceUnits, quantity);
  }

  private static void validateNotional(
      ReservationCommand request, long priceUnits, long quantity) {
    if (request.getNotionalUnits() != expectedNotionalUnits(priceUnits, quantity)) {
      throw new IllegalArgumentException(
          "notional.units must equal quantity.shares * limit_price.units");
    }
  }

  private static String uuid(String value, String fieldName) {
    if (value.isBlank()) {
      throw new IllegalArgumentException(fieldName + " must not be blank");
    }
    try {
      return UUID.fromString(value).toString();
    } catch (IllegalArgumentException invalid) {
      throw new IllegalArgumentException(fieldName + " must be a UUID", invalid);
    }
  }

  private static long expectedNotionalUnits(long priceUnits, long quantity) {
    try {
      return Math.multiplyExact(priceUnits, quantity);
    } catch (ArithmeticException overflow) {
      throw new IllegalArgumentException("notional exceeds fixed-point range", overflow);
    }
  }
}
