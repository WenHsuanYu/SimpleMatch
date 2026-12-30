package com.simplematch.riskservice.grpc;

import com.simplematch.proto.v1.SessionState;
import com.simplematch.proto.v1.Side;
import com.simplematch.proto.v1.risk.CancelOrderCommand;
import com.simplematch.riskservice.admission.AdmissionCommand;
import com.simplematch.riskservice.admission.AdmissionFailure;
import com.simplematch.riskservice.admission.AdmissionFixIdentity;
import com.simplematch.riskservice.admission.AdmissionIdentity;
import com.simplematch.riskservice.admission.AdmissionOrder;
import com.simplematch.riskservice.admission.AdmissionRoutingReference;
import com.simplematch.riskservice.admission.AdmissionValidationException;

/** Assembles a validated cancel command at the gRPC transport boundary. */
final class CancelOrderCommandAssembler {
  private CancelOrderCommandAssembler() {}

  static AdmissionCommand assemble(CancelOrderCommand command) {
    final AdmissionIdentity identity =
        new AdmissionIdentity(
            new AdmissionIdentity.CommandId(
                AdmissionFieldParser.uuid(command.getCommandId(), "command_id")),
            new AdmissionIdentity.OrderId(
                AdmissionFieldParser.uuid(command.getOrderId(), "order_id")),
            new AdmissionIdentity.AccountId(
                AdmissionFieldParser.uuid(command.getAccountId(), "account_id")));
    validateInstrument(command);
    validateIdentity(command);
    validateSession(command);
    return new AdmissionCommand(
        identity,
        new AdmissionOrder(
            new AdmissionOrder.Instrument(
                new AdmissionOrder.Symbol(command.getInstrument().getSymbol()),
                new AdmissionOrder.VenueMic(command.getInstrument().getVenueMic())),
            new AdmissionOrder.Characteristics(
                new AdmissionOrder.SideCode(command.getSide().name()),
                new AdmissionOrder.Quantity(1),
                new AdmissionOrder.LimitPriceUnits(null),
                new AdmissionOrder.OrderTypeCode("CANCEL"),
                new AdmissionOrder.TimeInForceCode("CANCEL")),
            AdmissionFieldParser.isoTradingDay(command.getTradingDay())),
        new AdmissionFixIdentity(
            new AdmissionFixIdentity.SenderCompId(command.getSenderCompId()),
            new AdmissionFixIdentity.TargetCompId(command.getTargetCompId()),
            new AdmissionFixIdentity.ClOrdId(command.getClOrdId())),
        new AdmissionRoutingReference(new AdmissionRoutingReference.RoutingSnapshotId(null)));
  }

  private static void validateInstrument(CancelOrderCommand command) {
    if (command.getInstrument().getSymbol().isBlank()
        || (!"XTAI".equals(command.getInstrument().getVenueMic())
            && !"ROCO".equals(command.getInstrument().getVenueMic()))) {
      throw new AdmissionValidationException(
          AdmissionFailure.invalidInstrument("symbol and supported venue are required"));
    }
  }

  private static void validateIdentity(CancelOrderCommand command) {
    if (command.getSide() == Side.SIDE_UNSPECIFIED
        || command.getOrigClOrdId().isBlank()
        || command.getSenderCompId().isBlank()
        || command.getTargetCompId().isBlank()
        || command.getClOrdId().isBlank()) {
      throw new AdmissionValidationException(
          AdmissionFailure.invalidCommand("cancel identity and side are required"));
    }
  }

  private static void validateSession(CancelOrderCommand command) {
    if (command.getSessionState() != SessionState.SESSION_STATE_CONTINUOUS) {
      throw new AdmissionValidationException(
          AdmissionFailure.unsupportedSession("cancel admission requires CONTINUOUS session"));
    }
  }
}
