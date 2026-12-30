package com.simplematch.quickfixgateway.fix;

import com.simplematch.quickfixgateway.wal.DurableIntentStore;
import quickfix.FieldNotFound;
import quickfix.Message;
import quickfix.SessionID;

/** Owns the durable admission path for a FIX NewOrderSingle message. */
final class NewOrderFixMessageHandler {
  private final NewOrderCommandPreparer commandPreparer;
  private final NewOrderDurableAdmission durableAdmission;
  private final NewOrderRejectionResponder rejectionResponder;
  private final AdmissionGate admissionGate;

  NewOrderFixMessageHandler(
      NewOrderCommandPreparer commandPreparer,
      NewOrderDurableAdmission durableAdmission,
      NewOrderRejectionResponder rejectionResponder,
      AdmissionGate admissionGate) {
    this.commandPreparer = commandPreparer;
    this.durableAdmission = durableAdmission;
    this.rejectionResponder = rejectionResponder;
    this.admissionGate = admissionGate;
  }

  /**
   * Runs validation, durable intent claim, risk admission, and the response path.
   *
   * @param message inbound FIX NewOrderSingle message
   * @param sessionId originating FIX session
   * @throws FieldNotFound when a rejection cannot inspect the available malformed-message fields
   */
  void handle(Message message, SessionID sessionId) throws FieldNotFound {
    try {
      final PreparedNewOrder preparedOrder = commandPreparer.prepare(message, sessionId);
      final var decision =
          durableAdmission.admit(preparedOrder, sessionId, admissionGate);
      if (decision.isEmpty()) {
        rejectionResponder.reject(
            new NewOrderPreparationFailure(
                admissionGate.newOrderFailure(), preparedOrder.preparedAt()),
            message,
            sessionId);
      } else if (decision.orElseThrow() == DurableIntentStore.ClaimType.CONFLICT) {
        rejectionResponder.reject(new NewOrderPreparationFailure(
            new FixInboundValidationFailure(
                "DUPLICATE_CL_ORD_ID_CONFLICT",
                "cl_ord_id already identifies a different order"),
            preparedOrder.preparedAt()), message, sessionId);
      }
    } catch (NewOrderPreparationFailure failure) {
      rejectionResponder.reject(failure, message, sessionId);
    }
  }
}
