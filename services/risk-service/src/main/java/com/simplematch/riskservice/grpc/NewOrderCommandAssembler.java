package com.simplematch.riskservice.grpc;

import com.simplematch.proto.v1.Currency;
import com.simplematch.proto.v1.OrderType;
import com.simplematch.proto.v1.SessionState;
import com.simplematch.proto.v1.Side;
import com.simplematch.proto.v1.TimeInForce;
import com.simplematch.proto.v1.risk.NewOrderCommand;
import com.simplematch.riskservice.admission.AdmissionCommand;
import com.simplematch.riskservice.admission.AdmissionFailure;
import com.simplematch.riskservice.admission.AdmissionFixIdentity;
import com.simplematch.riskservice.admission.AdmissionIdentity;
import com.simplematch.riskservice.admission.AdmissionOrder;
import com.simplematch.riskservice.admission.AdmissionRoutingReference;
import com.simplematch.riskservice.admission.AdmissionValidationException;
import java.util.UUID;

/** Assembles a validated new-order command at the gRPC transport boundary. */
final class NewOrderCommandAssembler {
  private NewOrderCommandAssembler() {}

  static AdmissionCommand assemble(NewOrderCommand command) {
    final UUID commandId = AdmissionFieldParser.uuid(command.getCommandId(), "command_id");
    final UUID orderId = AdmissionFieldParser.uuid(command.getOrderId(), "order_id");
    if (!commandId.equals(orderId)) {
      throw new AdmissionValidationException(
          AdmissionFailure.invalidCommand("new-order command_id must equal order_id"));
    }
    final AdmissionIdentity identity =
        new AdmissionIdentity(
            new AdmissionIdentity.CommandId(commandId),
            new AdmissionIdentity.OrderId(orderId),
            new AdmissionIdentity.AccountId(
                AdmissionFieldParser.uuid(command.getAccountId(), "account_id")));
    final String venue = validateInstrument(command);
    validateCharacteristics(command);
    validateSession(command);
    final Long limitPrice =
        command.getOrderType() == OrderType.ORDER_TYPE_LIMIT
            ? AdmissionFieldParser.positive(command.getLimitPriceUnits(), "limit_price")
            : null;
    final AdmissionOrder order =
        new AdmissionOrder(
            new AdmissionOrder.Instrument(
                new AdmissionOrder.Symbol(command.getInstrument().getSymbol()),
                new AdmissionOrder.VenueMic(venue)),
            new AdmissionOrder.Characteristics(
                new AdmissionOrder.SideCode(command.getSide().name()),
                new AdmissionOrder.Quantity(command.getQuantityShares()),
                new AdmissionOrder.LimitPriceUnits(limitPrice),
                new AdmissionOrder.OrderTypeCode(command.getOrderType().name()),
                new AdmissionOrder.TimeInForceCode(command.getTif().name())),
            AdmissionFieldParser.requiredTradingDay(command.getTradingDay()));
    validateFixIdentity(command);
    final UUID routingSnapshotId =
        command.getRoutingSnapshotId().isBlank()
            ? null
            : AdmissionFieldParser.uuid(command.getRoutingSnapshotId(), "routing_snapshot_id");
    return new AdmissionCommand(
        identity,
        order,
        new AdmissionFixIdentity(
            new AdmissionFixIdentity.SenderCompId(command.getSenderCompId()),
            new AdmissionFixIdentity.TargetCompId(command.getTargetCompId()),
            new AdmissionFixIdentity.ClOrdId(command.getClOrdId())),
        new AdmissionRoutingReference(
            new AdmissionRoutingReference.RoutingSnapshotId(routingSnapshotId)));
  }

  private static String validateInstrument(NewOrderCommand command) {
    if (command.getInstrument().getSymbol().isBlank()) {
      throw new AdmissionValidationException(
          AdmissionFailure.invalidInstrument("symbol is required"));
    }
    final String venue = command.getInstrument().getVenueMic();
    if (!"XTAI".equals(venue) && !"ROCO".equals(venue)) {
      throw new AdmissionValidationException(
          AdmissionFailure.invalidInstrument("venue_mic must be XTAI or ROCO"));
    }
    return venue;
  }

  private static void validateCharacteristics(NewOrderCommand command) {
    if (command.getSide() == Side.SIDE_UNSPECIFIED || command.getQuantityShares() <= 0) {
      throw new AdmissionValidationException(
          AdmissionFailure.invalidCommand("side and positive quantity are required"));
    }
    if (command.getOrderType() == OrderType.ORDER_TYPE_UNSPECIFIED
        || command.getTif() == TimeInForce.TIME_IN_FORCE_UNSPECIFIED
        || command.getCurrency() != Currency.CURRENCY_TWD) {
      throw new AdmissionValidationException(
          AdmissionFailure.invalidCommand(
              "order type, time-in-force, and TWD currency are required"));
    }
  }

  private static void validateSession(NewOrderCommand command) {
    if (command.getSessionState() != SessionState.SESSION_STATE_CONTINUOUS) {
      throw new AdmissionValidationException(
          AdmissionFailure.unsupportedSession("new-order admission requires CONTINUOUS session"));
    }
  }

  private static void validateFixIdentity(NewOrderCommand command) {
    if (command.getSenderCompId().isBlank()
        || command.getTargetCompId().isBlank()
        || command.getClOrdId().isBlank()) {
      throw new AdmissionValidationException(
          AdmissionFailure.invalidCommand("sender, target, and cl_ord_id are required"));
    }
  }
}
