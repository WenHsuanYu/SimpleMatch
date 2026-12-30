package com.simplematch.accountservice.grpc;

import com.simplematch.accountservice.authority.AccountAmounts;
import com.simplematch.accountservice.config.AccountServiceProperties;
import com.simplematch.accountservice.reservation.ReservationService;
import com.simplematch.accountservice.reservation.ReservationInvariantException;
import com.simplematch.accountservice.reservation.ReservationRecord;
import com.simplematch.accountservice.reservation.ReservationRequestConflictException;
import com.simplematch.accountservice.reservation.ReserveOperation;
import com.simplematch.proto.v1.EventMetadata;
import com.simplematch.proto.v1.account.AccountLifecycleEvent;
import com.simplematch.proto.v1.account.AccountLifecycleState;
import com.simplematch.proto.v1.account.AccountReservationServiceGrpc;
import com.simplematch.proto.v1.account.ReservationCommand;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

/** Adapts the typed v2 reservation RPC to the Account Authority application service. */
@Service
@RequiredArgsConstructor
public final class GrpcReservationService
    extends AccountReservationServiceGrpc.AccountReservationServiceImplBase {
  private final ReservationService reservationService;

  /**
   * Reserves authority and returns the resulting lifecycle state without opening a caller scope.
   */
  @Override
  public void reserve(
      ReservationCommand request, StreamObserver<AccountLifecycleEvent> responseObserver) {
    final ReserveOperation operation;
    try {
      operation = GrpcReservationCommandAdapter.toReserveOperation(request);
    } catch (IllegalArgumentException invalid) {
      responseObserver.onError(
          Status.INVALID_ARGUMENT.withDescription(invalid.getMessage()).asRuntimeException());
      return;
    } catch (RuntimeException failure) {
      responseObserver.onError(
          Status.INTERNAL.withDescription("failed to validate reservation command")
              .asRuntimeException());
      return;
    }
    if (Context.current().isCancelled()) {
      responseObserver.onError(
          Status.CANCELLED.withDescription("client cancelled reservation request")
              .asRuntimeException());
      return;
    }

    final AccountLifecycleEvent outcome;
    try {
      final ReservationRecord reservation =
          reservationService.reserve(operation);
      outcome = toOutcome(request, reservation);
    } catch (ReservationRequestConflictException conflict) {
      responseObserver.onError(
          Status.ALREADY_EXISTS.withDescription("reservation request conflicts with existing facts")
              .asRuntimeException());
      return;
    } catch (ReservationInvariantException invariant) {
      responseObserver.onError(
          Status.FAILED_PRECONDITION
              .withDescription("account reservation invariant failed")
              .asRuntimeException());
      return;
    } catch (RuntimeException failure) {
      responseObserver.onError(
          Status.INTERNAL.withDescription("failed to persist reservation").asRuntimeException());
      return;
    }
    // The Account operation has returned. Observer errors cannot be reclassified as input errors.
    responseObserver.onNext(outcome);
    responseObserver.onCompleted();
  }

  private AccountLifecycleEvent toOutcome(
      ReservationCommand request, ReservationRecord reservation) {
    return AccountLifecycleEvent.newBuilder()
        .setMetadata(responseMetadata(request.getMetadata(), request.getCommandId()))
        .setOrderId(reservation.orderId())
        .setAccountId(reservation.accountId())
        .setState(toLifecycleState(reservation))
        .setReservedNotionalUnits(AccountAmounts.toFixedUnits(reservation.reservedNotional()))
        .setReservedQuantityShares(reservation.remainingQuantity())
        .setReasonCode(reservation.reasonCode())
        .setReasonDetail(reservation.reasonText())
        .build();
  }

  private EventMetadata responseMetadata(EventMetadata requestMetadata, String commandId) {
    final EventMetadata.Builder metadata =
        EventMetadata.newBuilder()
            .setEventId(requestMetadata.getEventId())
            .setCreatedAtUnixMs(requestMetadata.getCreatedAtUnixMs())
            .setSourceService(AccountServiceProperties.SERVICE_NAME)
            .setCausationId(commandId);
    if (!requestMetadata.getCorrelationId().isBlank()) {
      metadata.setCorrelationId(requestMetadata.getCorrelationId());
    }
    return metadata.build();
  }

  private AccountLifecycleState toLifecycleState(ReservationRecord reservation) {
    return switch (reservation.status()) {
      case RESERVATION_STATUS_ACCEPTED -> AccountLifecycleState.ACCOUNT_LIFECYCLE_STATE_RESERVED;
      case RESERVATION_STATUS_REJECTED -> AccountLifecycleState.ACCOUNT_LIFECYCLE_STATE_REJECTED;
      case RESERVATION_STATUS_RELEASED -> AccountLifecycleState.ACCOUNT_LIFECYCLE_STATE_RELEASED;
      case RESERVATION_STATUS_APPLIED -> AccountLifecycleState.ACCOUNT_LIFECYCLE_STATE_FILLED;
    };
  }
}
