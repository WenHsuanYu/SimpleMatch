package com.simplematch.riskservice.admission;

import com.simplematch.proto.v1.EventMetadata;
import com.simplematch.proto.v1.Side;
import com.simplematch.proto.v1.VenueInstrument;
import com.simplematch.proto.v1.account.AccountLifecycleState;
import com.simplematch.proto.v1.account.AccountReservationServiceGrpc;
import com.simplematch.proto.v1.account.ReservationAction;
import com.simplematch.proto.v1.account.ReservationCommand;
import io.grpc.Channel;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import lombok.extern.log4j.Log4j2;

/**
 * Bridges risk admission to account reservation without holding a local transaction.
 *
 * <p>The admission application service invokes this adapter only between its local transactions.
 */
@Log4j2
public final class GrpcAccountReservationClient implements AccountReservationClient {
  private final AccountReservationServiceGrpc.AccountReservationServiceBlockingStub account;
  private final Duration fallbackDeadline;

  /** Uses the Boot-managed Account channel whose default.deadline governs RPC timeouts. */
  public GrpcAccountReservationClient(Channel channel) {
    this(channel, null);
  }

  /** Uses the Account channel with a fallback deadline applied only when no caller deadline exists. */
  public GrpcAccountReservationClient(Channel channel, Duration fallbackDeadline) {
    this.account = AccountReservationServiceGrpc.newBlockingStub(channel);
    this.fallbackDeadline = fallbackDeadline;
  }

  /** Calls account-service with the same UUID command identity used by the saga journal. */
  @Override
  public ReservationOutcome reserve(AdmissionCommand command) {
    final AdmissionIdentity identity = command.identity();
    final AdmissionOrder order = command.order();
    final AdmissionOrder.Characteristics characteristics = order.characteristics();
    final Long limitPriceUnits = characteristics.limitPrice().value();
    final String commandId = identity.commandId().value().toString();
    final String orderId = identity.orderId().value().toString();
    final ReservationCommand request =
        ReservationCommand.newBuilder()
            .setMetadata(
                EventMetadata.newBuilder()
                    .setEventId(commandId)
                    .setCreatedAtUnixMs(System.currentTimeMillis())
                    .setSourceService("risk-service")
                    .setCorrelationId(commandId)
                    .build())
            .setCommandId(commandId)
            .setOrderId(orderId)
            .setAccountId(identity.accountId().value().toString())
            .setAction(ReservationAction.RESERVATION_ACTION_RESERVE)
            .setInstrument(
                VenueInstrument.newBuilder()
                    .setSymbol(order.instrument().symbol().value())
                    .setVenueMic(order.instrument().venueMic().value())
                    .build())
            .setSide(side(characteristics.side().value()))
            .setQuantityShares(characteristics.quantity().value())
            .setLimitPriceUnits(limitPriceUnits == null ? 0L : limitPriceUnits)
            .setNotionalUnits(notionalUnits(limitPriceUnits, characteristics.quantity().value()))
            .setTradingDay(order.tradingDay().toString())
            .build();
    return reserve(request);
  }

  private ReservationOutcome reserve(ReservationCommand request) {
    try {
      final var stub =
          Context.current().getDeadline() != null || fallbackDeadline == null
              ? account
              : account.withDeadlineAfter(fallbackDeadline.toMillis(), TimeUnit.MILLISECONDS);
      final var response = stub.reserve(request);
      if (response.getState() == AccountLifecycleState.ACCOUNT_LIFECYCLE_STATE_RESERVED
          || response.getState() == AccountLifecycleState.ACCOUNT_LIFECYCLE_STATE_FILLED) {
        return ReservationOutcome.ACCEPTED;
      }
      return ReservationOutcome.rejected(response.getReasonCode(), response.getReasonDetail());
    } catch (StatusRuntimeException failure) {
      return translate(failure);
    }
  }

  private ReservationOutcome translate(StatusRuntimeException failure) {
    if (Status.fromThrowable(failure).getCode() == Status.Code.INVALID_ARGUMENT) {
      log.debug("Account reservation returned INVALID_ARGUMENT.");
      return ReservationOutcome.rejected(
          "INVALID_COMMAND", "account reservation command was invalid");
    }
    throw transportFailure(failure);
  }

  private RuntimeException transportFailure(StatusRuntimeException failure) {
    return switch (Status.fromThrowable(failure).getCode()) {
      case ALREADY_EXISTS -> new AdmissionConflictException();
      case FAILED_PRECONDITION -> new AdmissionInvariantException(failure);
      case DEADLINE_EXCEEDED, UNAVAILABLE, RESOURCE_EXHAUSTED ->
          new AdmissionUnavailableException(failure);
      default -> new AdmissionAccountFailureException(failure);
    };
  }

  private Side side(String value) {
    return switch (value) {
      case "SIDE_BUY", "BUY" -> Side.SIDE_BUY;
      case "SIDE_SELL", "SELL" -> Side.SIDE_SELL;
      default -> throw new IllegalArgumentException("unsupported admission side: " + value);
    };
  }

  private long notionalUnits(Long priceUnits, long quantity) {
    if (priceUnits == null) {
      return 0L;
    }
    try {
      return Math.multiplyExact(priceUnits, quantity);
    } catch (ArithmeticException overflow) {
      throw new IllegalArgumentException(
          "reservation notional exceeds fixed-point range", overflow);
    }
  }
}
