package com.simplematch.riskservice.grpc;

import com.simplematch.riskservice.admission.AdmissionBackpressureException;
import com.simplematch.riskservice.admission.AdmissionBackpressureException.Reason;
import com.simplematch.riskservice.admission.AdmissionConflictException;
import com.simplematch.riskservice.admission.AdmissionUnavailableException;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

/** Maps admission failures to stable gRPC codes without exposing exception details to clients. */
final class AdmissionGrpcFailureMapper {
  private AdmissionGrpcFailureMapper() {}

  static StatusRuntimeException map(RuntimeException failure) {
    final Status status;
    if (failure instanceof AdmissionConflictException) {
      status = Status.ALREADY_EXISTS.withDescription("admission business identity already exists");
    } else if (failure instanceof AdmissionUnavailableException) {
      status = Status.UNAVAILABLE.withDescription("account reservation is temporarily unavailable");
    } else if (failure instanceof AdmissionBackpressureException backpressure) {
      status = backpressureStatus(backpressure.reason());
    } else {
      status = Status.INTERNAL.withDescription("risk request failed");
    }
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
