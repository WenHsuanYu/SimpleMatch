package com.simplematch.riskservice.grpc;

import com.simplematch.proto.v1.risk.CancelOrderCommand;
import com.simplematch.proto.v1.risk.NewOrderCommand;
import com.simplematch.riskservice.admission.AdmissionCommand;
import com.simplematch.riskservice.admission.AdmissionFailure;
import com.simplematch.riskservice.admission.AdmissionValidationException;
import org.springframework.stereotype.Component;

/** Validates and converts v2 protobuf order commands at the gRPC boundary. */
@Component
public class GrpcAdmissionCommandValidator {
  /** Converts a valid v2 command into the journal's transport-independent carrier. */
  public AdmissionCommand validate(NewOrderCommand command) {
    if (command == null) {
      throw new AdmissionValidationException(
          AdmissionFailure.invalidCommand("new order command is required"));
    }
    return NewOrderCommandAssembler.assemble(command);
  }

  /** Converts a valid cancel command into the same durable identity carrier. */
  public AdmissionCommand validateCancel(CancelOrderCommand command) {
    if (command == null) {
      throw new AdmissionValidationException(
          AdmissionFailure.invalidCommand("cancel command is required"));
    }
    return CancelOrderCommandAssembler.assemble(command);
  }
}
