package com.simplematch.riskservice.grpc;

import com.simplematch.proto.v1.risk.CloseTradingSessionRequest;
import com.simplematch.proto.v1.risk.CloseTradingSessionResponse;
import com.simplematch.proto.v1.risk.TradingSessionOperationsServiceGrpc;
import com.simplematch.riskservice.admission.PendingAdmissionsBlockCloseException;
import com.simplematch.riskservice.admission.TradingSessionBarrierService;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import lombok.extern.log4j.Log4j2;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.TransactionTimedOutException;

/** Exposes Risk-owned trading-session barrier publication to operational coordination. */
@Service
@Log4j2
public final class GrpcTradingSessionService
    extends TradingSessionOperationsServiceGrpc.TradingSessionOperationsServiceImplBase {
  private final TradingSessionBarrierService barriers;

  /**
   * Creates the transport adapter over Risk's durable barrier application service.
   *
   * @param barriers application service that owns deterministic barrier persistence
   */
  public GrpcTradingSessionService(TradingSessionBarrierService barriers) {
    this.barriers = barriers;
  }

  /**
   * Durably accepts the deterministic Close Barrier set for one trading session.
   *
   * @param request trading-session close request
   * @param responseObserver generated gRPC response observer
   */
  @Override
  public void closeTradingSession(
      CloseTradingSessionRequest request,
      StreamObserver<CloseTradingSessionResponse> responseObserver) {
    if (Context.current().isCancelled()) {
      responseObserver.onError(
          Status.CANCELLED.withDescription("client cancelled request").asRuntimeException());
      return;
    }
    try {
      barriers.publishCloseBarriers(request.getTradingSessionId());
      responseObserver.onNext(CloseTradingSessionResponse.getDefaultInstance());
      responseObserver.onCompleted();
    } catch (PendingAdmissionsBlockCloseException pending) {
      if (log.isWarnEnabled()) {
        log.warn(
            "Risk cannot close trading session while pending admissions remain: tradingSessionId={}",
            request.getTradingSessionId());
      }
      responseObserver.onError(
          Status.UNAVAILABLE
              .withDescription("pending admissions must finalize before closing trading session")
              .asRuntimeException());
    } catch (IllegalArgumentException invalid) {
      responseObserver.onError(
          Status.INVALID_ARGUMENT.withDescription(invalid.getMessage()).asRuntimeException());
    } catch (RuntimeException failure) {
      respondWithPersistenceFailure(request, responseObserver, failure);
    }
  }

  private void respondWithPersistenceFailure(
      CloseTradingSessionRequest request,
      StreamObserver<CloseTradingSessionResponse> responseObserver,
      RuntimeException failure) {
    if (isTemporarilyUnavailable(failure)) {
      if (log.isErrorEnabled()) {
        log.error(
            "Risk cannot persist the trading-session Close Barrier now: tradingSessionId={}",
            request.getTradingSessionId(),
            failure);
      }
      responseObserver.onError(
          Status.UNAVAILABLE
              .withDescription(
                  "trading-session Close Barrier persistence is temporarily unavailable")
              .asRuntimeException());
      return;
    }

    if (log.isErrorEnabled()) {
      log.error(
          "Risk encountered an unexpected error during trading-session close: tradingSessionId={}",
          request.getTradingSessionId(),
          failure);
    }
    responseObserver.onError(
        Status.INTERNAL
            .withDescription("unexpected trading-session close failure")
            .asRuntimeException());
  }

  private boolean isTemporarilyUnavailable(RuntimeException failure) {
    return failure instanceof TransientDataAccessException
        || failure instanceof RecoverableDataAccessException
        || failure instanceof DataAccessResourceFailureException
        || failure instanceof CannotCreateTransactionException
        || failure instanceof TransactionTimedOutException;
  }
}
