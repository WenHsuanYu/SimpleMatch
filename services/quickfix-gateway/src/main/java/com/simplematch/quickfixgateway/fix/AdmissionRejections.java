package com.simplematch.quickfixgateway.fix;

/** Renders stable FIX validation failures from the gate's domain state. */
final class AdmissionRejections {
  private AdmissionRejections() {}

  /** Returns the rejection sent for a blocked new order. */
  static FixInboundValidationFailure forNewOrder(AdmissionGate.State state) {
    return forOperation("new order", state);
  }

  /** Returns the rejection sent for a blocked cancellation. */
  static FixInboundValidationFailure forCancellation(AdmissionGate.State state) {
    return forOperation("cancellation", state);
  }

  private static FixInboundValidationFailure forOperation(
      String operation, AdmissionGate.State state) {
    return new FixInboundValidationFailure(
        AdmissionReasons.forState(state),
        operation + " admission is unavailable while gateway state is " + state);
  }
}
