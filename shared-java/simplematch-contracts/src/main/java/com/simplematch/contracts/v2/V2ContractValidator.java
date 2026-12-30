package com.simplematch.contracts.v2;

import com.simplematch.proto.v1.EventMetadata;
import com.simplematch.proto.v1.SessionState;
import com.simplematch.proto.v1.risk.CancelOrderCommand;
import com.simplematch.proto.v1.risk.NewOrderCommand;

/** Validates values before they cross the command-contract seam. */
public final class V2ContractValidator {
  /** Validates the common envelope that every command and event carries. */
  public void validate(EventMetadata metadata) {
    if (metadata == null) {
      throw new DomainValidationException("metadata is required");
    }
    V2Identifiers.EventId.parse(metadata.getEventId());
    if (metadata.getCreatedAtUnixMs() <= 0) {
      throw new DomainValidationException("created_at_unix_ms must be positive");
    }
    requiredText(metadata.getSourceService(), "source_service");
    V2Identifiers.CommandId.parse(metadata.getCorrelationId());
    if (!metadata.getCausationId().isBlank()) {
      V2Identifiers.EventId.parse(metadata.getCausationId());
    }
  }

  /** Validates a new-order command before durable admission. */
  public void validate(NewOrderCommand command) {
    if (command == null) {
      throw new DomainValidationException("new order command is required");
    }
    validateNewOrderIdentity(command);
    NewOrderCharacteristicsValidator.validate(command);
    validateFixIdentity(
        command.getSenderCompId(), command.getTargetCompId(), command.getClOrdId(), "");
  }

  /** Validates a cancel-order command before durable admission. */
  public void validate(CancelOrderCommand command) {
    if (command == null) {
      throw new DomainValidationException("cancel order command is required");
    }
    validate(command.getMetadata());
    V2Identifiers.CommandId.parse(command.getCommandId());
    V2Identifiers.OrderId.parse(command.getOrderId());
    V2Identifiers.AccountId.parse(command.getAccountId());
    validateInstrument(command.getInstrument().getSymbol(), command.getInstrument().getVenueMic());
    TradingDay.parse(command.getTradingDay());
    if (command.getSessionState() == SessionState.SESSION_STATE_UNSPECIFIED) {
      throw new DomainValidationException("session_state is required");
    }
    validateFixIdentity(
        command.getSenderCompId(),
        command.getTargetCompId(),
        command.getClOrdId(),
        command.getOrigClOrdId());
  }

  private void validateNewOrderIdentity(NewOrderCommand command) {
    validate(command.getMetadata());
    V2Identifiers.CommandId.parse(command.getCommandId());
    V2Identifiers.OrderId.parse(command.getOrderId());
    V2Identifiers.AccountId.parse(command.getAccountId());
    validateInstrument(command.getInstrument().getSymbol(), command.getInstrument().getVenueMic());
  }

  private void validateInstrument(String symbol, String venueMic) {
    requiredText(symbol, "instrument.symbol");
    VenueMic.parse(venueMic);
  }

  private void validateFixIdentity(
      String senderCompId, String targetCompId, String clOrdId, String origClOrdId) {
    requiredText(senderCompId, "sender_comp_id");
    requiredText(targetCompId, "target_comp_id");
    requiredText(clOrdId, "cl_ord_id");
    if (origClOrdId == null) {
      throw new DomainValidationException("orig_cl_ord_id must not be null");
    }
  }

  private void requiredText(String value, String fieldName) {
    if (value == null || value.isBlank()) {
      throw new DomainValidationException(fieldName + " is required");
    }
  }
}
