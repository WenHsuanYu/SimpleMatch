package com.simplematch.riskservice.grpc;

import com.simplematch.riskservice.admission.AdmissionBackpressureException;
import com.simplematch.riskservice.admission.AdmissionBackpressureException.Reason;
import com.simplematch.riskservice.admission.AdmissionConflictException;
import com.simplematch.riskservice.admission.AdmissionUnavailableException;
import com.simplematch.riskservice.admission.TradingSessionClosedException;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

/** Maps admission failures to stable gRPC codes without exposing exception details to clients. */
final class GrpcAdmissionFailureMapper {
  private GrpcAdmissionFailureMapper() {}

  static StatusRuntimeException map(RuntimeException failure) {
    final Status status = switch (failure) {
      case AdmissionConflictException _ ->
          Status.ALREADY_EXISTS.withDescription("admission business identity already exists");
      case TradingSessionClosedException _ ->
          Status.FAILED_PRECONDITION.withDescription("trading session is closed");
      case AdmissionUnavailableException _ ->
          Status.UNAVAILABLE.withDescription("account reservation is temporarily unavailable");
      case AdmissionBackpressureException backpressure ->
          backpressureStatus(backpressure.reason());
      case null, default ->
          Status.INTERNAL.withDescription("risk request failed");
    };
    return status.asRuntimeException();
  }

  private static Status backpressureStatus(Reason reason) {
    return switch (reason) {
      case BACKLOG_EXCEEDED ->
          Status.RESOURCE_EXHAUSTED.withDescription("admission capacity is temporarily limited");
      case METRIC_MISSING, METRIC_INVALID, METRIC_STALE, METRIC_UNAVAILABLE ->
          Status.UNAVAILABLE.withDescription("admission availability cannot be determined");
      case null -> Status.INTERNAL.withDescription("risk request failed");
    };
  }
}
