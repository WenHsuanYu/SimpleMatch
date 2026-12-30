package com.simplematch.accountservice.grpc;

import com.simplematch.accountservice.authority.AccountAmounts;
import com.simplematch.accountservice.authority.AccountId;
import com.simplematch.accountservice.authority.AccountLimit;
import com.simplematch.accountservice.authority.AccountPosition;
import com.simplematch.accountservice.authority.AccountPositionIdentity;
import com.simplematch.accountservice.reservation.ReservationInvariantException;
import com.simplematch.accountservice.reservation.ReservationService;
import com.simplematch.proto.v1.account.AccountCapacitySnapshot;
import com.simplematch.proto.v1.account.AccountProvisioningServiceGrpc;
import com.simplematch.proto.v1.account.ProvisionAccountLimitRequest;
import com.simplematch.proto.v1.account.ProvisionAccountLimitResponse;
import com.simplematch.proto.v1.account.ProvisionAccountPositionRequest;
import com.simplematch.proto.v1.account.ProvisionAccountPositionResponse;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

/** Adapts typed Account provisioning RPCs to the authoritative Account domain service. */
@Service
@RequiredArgsConstructor
public final class GrpcAccountProvisioningService
    extends AccountProvisioningServiceGrpc.AccountProvisioningServiceImplBase {
  private final ReservationService reservationService;

  @Override
  public void provisionLimit(
      ProvisionAccountLimitRequest request,
      StreamObserver<ProvisionAccountLimitResponse> responseObserver) {
    final AccountId accountId;
    final LocalDate tradingDay;
    final BigDecimal totalNotional;
    try {
      accountId = AccountId.parse(request.getAccountId());
      tradingDay = parseTradingDay(request.getTradingDay());
      totalNotional =
          AccountAmounts.aggregateAmount(
              BigDecimal.valueOf(request.getLimitTotalNotionalUnits(), AccountAmounts.TWD_SCALE),
              "limit_total_notional");
    } catch (IllegalArgumentException invalid) {
      responseObserver.onError(
          Status.INVALID_ARGUMENT.withDescription(invalid.getMessage()).asRuntimeException());
      return;
    }
    if (Context.current().isCancelled()) {
      responseObserver.onError(
          Status.CANCELLED.withDescription("client cancelled limit provisioning")
              .asRuntimeException());
      return;
    }

    final AccountLimit limit;
    try {
      limit = reservationService.provisionLimit(accountId.wireValue(), tradingDay, totalNotional);
    } catch (ReservationInvariantException invariant) {
      responseObserver.onError(
          Status.FAILED_PRECONDITION.withDescription(invariant.getMessage()).asRuntimeException());
      return;
    } catch (RuntimeException failure) {
      responseObserver.onError(
          Status.INTERNAL.withDescription("failed to provision account limit")
              .asRuntimeException());
      return;
    }
    responseObserver.onNext(toLimitResponse(limit));
    responseObserver.onCompleted();
  }

  @Override
  public void provisionPosition(
      ProvisionAccountPositionRequest request,
      StreamObserver<ProvisionAccountPositionResponse> responseObserver) {
    final AccountPositionIdentity identity;
    final long longQuantity = request.getLongQuantityShares();
    try {
      identity = new AccountPositionIdentity(AccountId.parse(request.getAccountId()), request.getSymbol());
      if (longQuantity < 0) {
        throw new IllegalArgumentException("long_quantity_shares must be non-negative");
      }
    } catch (IllegalArgumentException invalid) {
      responseObserver.onError(
          Status.INVALID_ARGUMENT.withDescription(invalid.getMessage()).asRuntimeException());
      return;
    }
    if (Context.current().isCancelled()) {
      responseObserver.onError(
          Status.CANCELLED.withDescription("client cancelled position provisioning")
              .asRuntimeException());
      return;
    }

    final AccountPosition position;
    try {
      position =
          reservationService.provisionPosition(
              identity.accountId().wireValue(), identity.symbol(), longQuantity);
    } catch (ReservationInvariantException invariant) {
      responseObserver.onError(
          Status.FAILED_PRECONDITION.withDescription(invariant.getMessage()).asRuntimeException());
      return;
    } catch (RuntimeException failure) {
      responseObserver.onError(
          Status.INTERNAL.withDescription("failed to provision account position")
              .asRuntimeException());
      return;
    }
    responseObserver.onNext(toPositionResponse(position));
    responseObserver.onCompleted();
  }

  private static LocalDate parseTradingDay(String rawTradingDay) {
    if (rawTradingDay == null || rawTradingDay.isBlank()) {
      throw new IllegalArgumentException("trading_day is required");
    }
    try {
      return LocalDate.parse(rawTradingDay);
    } catch (DateTimeParseException invalid) {
      throw new IllegalArgumentException("trading_day must be ISO-8601 YYYY-MM-DD", invalid);
    }
  }

  private static ProvisionAccountLimitResponse toLimitResponse(AccountLimit limit) {
    return ProvisionAccountLimitResponse.newBuilder()
        .setAccountId(limit.accountId())
        .setCapacity(
            AccountCapacitySnapshot.newBuilder()
                .setTradingDay(limit.tradingDay().toString())
                .setRevision(limit.version())
                .setApprovedNotional(limit.limitTotalNotional().toPlainString())
                .setReservedNotional(limit.reservedNotional().toPlainString())
                .setUtilizedNotional(limit.utilizedNotional().toPlainString())
                .setAvailableNotional(limit.availableNotional().toPlainString())
                .build())
        .build();
  }

  private static ProvisionAccountPositionResponse toPositionResponse(AccountPosition position) {
    return ProvisionAccountPositionResponse.newBuilder()
        .setAccountId(position.accountId())
        .setSymbol(position.symbol())
        .setLongQuantityShares(position.longQuantity())
        .setReservedLongQuantityShares(position.reservedLongQuantity())
        .setVersion(position.version())
        .build();
  }
}
