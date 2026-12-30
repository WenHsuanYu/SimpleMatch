package com.simplematch.contracts.matching.runtime.v1;

import com.google.protobuf.ByteString;
import com.simplematch.proto.v1.CancellationReason;
import com.simplematch.proto.v1.Side;
import com.simplematch.proto.v1.matching.MatchingEvent;
import com.simplematch.proto.v1.matching.OrderRested;
import com.simplematch.proto.v1.matching.OrderTerminal;
import com.simplematch.proto.v1.matching.TradeExecuted;
import com.simplematch.proto.v1.matching.TradeLeg;
import com.simplematch.proto.v1.matching.TradeLegState;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.UUID;

/** Validates the final-event wire contract before a critical consumer applies business effects. */
final class FinalMatchingEventValidator {
  private static final int FINAL_SCHEMA_VERSION = 1;
  static final int MAX_PARTITION_COUNT = 15;

  private FinalMatchingEventValidator() {}

  static void validate(MatchingEvent event) {
    require(event.getSchemaVersion() == FINAL_SCHEMA_VERSION,
        "unsupported final matching event schema");
    requireEventKey(event.getEventId(), "eventId");
    requireUuid(event.getSourceCommandId(), "sourceCommandId");
    require(!event.getTradingSessionId().isBlank(), "tradingSessionId must not be blank");
    require(!event.getRoutingAlgorithmVersion().isBlank(),
        "routingAlgorithmVersion must not be blank");
    require(event.getPartitionId() >= 0 && event.getPartitionId() < MAX_PARTITION_COUNT,
        "partitionId must be between 0 and 14");
    require(event.getSourceInputOffset() >= 0, "sourceInputOffset must not be negative");
    require(event.getOutputIndex() >= 0, "outputIndex must not be negative");
    LocalDate.parse(event.getArtifactIdentity().getTradingDay());
    requireCanonicalHex(
        event.getArtifactIdentity().getContentSha256(), "artifact content SHA-256");

    final UUID sourceCommandId = UUID.fromString(event.getSourceCommandId());
    final byte[] expectedEventId =
        MatchingEventKey.encode(sourceCommandId, event.getOutputIndex());
    require(Arrays.equals(expectedEventId, event.getEventId().toByteArray()),
        "eventId does not match the composite Matching event key");

    switch (event.getEventType()) {
      case MATCHING_EVENT_TYPE_ORDER_RESTED -> {
        require(event.getEventCase() == MatchingEvent.EventCase.ORDER_RESTED,
            "rested event payload mismatch");
        validateRested(event.getOrderRested());
      }
      case MATCHING_EVENT_TYPE_TRADE_EXECUTED -> {
        require(event.getEventCase() == MatchingEvent.EventCase.TRADE_EXECUTED,
            "trade event payload mismatch");
        validateTrade(event);
      }
      case MATCHING_EVENT_TYPE_ORDER_CANCELLED -> {
        require(event.getEventCase() == MatchingEvent.EventCase.ORDER_CANCELLED,
            "cancelled event payload mismatch");
        validateTerminal(event.getOrderCancelled(), false);
      }
      case MATCHING_EVENT_TYPE_ORDER_EXPIRED -> {
        require(event.getEventCase() == MatchingEvent.EventCase.ORDER_EXPIRED,
            "expired event payload mismatch");
        validateTerminal(event.getOrderExpired(), true);
      }
      default -> throw new IllegalArgumentException("final matching event type is required");
    }
  }

  private static void validateRested(OrderRested rested) {
    validateParticipant(rested.getOrderId(), rested.getAccountId());
    validateInstrument(rested.getInstrument().getVenueMic(), rested.getInstrument().getSymbol());
    requireKnownSide(rested.getSide());
    require(rested.getLeavesQuantityShares() > 0, "rested leaves quantity must be positive");
    require(rested.getRestingPriceUnits() > 0, "rested price must be positive");
  }

  private static void validateTrade(MatchingEvent event) {
    final TradeExecuted trade = event.getTradeExecuted();
    validateInstrument(trade.getInstrument().getVenueMic(), trade.getInstrument().getSymbol());
    requireKnownSide(trade.getAggressorSide());
    require(trade.getQuantityShares() > 0, "trade quantity must be positive");
    require(trade.getPriceUnits() > 0, "trade price must be positive");
    require(trade.hasExecutedAtUnixMs(), "trade executed_at_unix_ms is required");
    require(trade.getExecutedAtUnixMs() >= 0, "trade executed_at_unix_ms must not be negative");
    validateLeg(trade.getMaker(), "maker", trade.getQuantityShares());
    validateLeg(trade.getTaker(), "taker", trade.getQuantityShares());
    require(!trade.getMaker().getOrderId().equals(trade.getTaker().getOrderId()),
        "maker and taker order identities must differ");
    require(trade.getMaker().getSide() != trade.getTaker().getSide(),
        "maker and taker sides must differ");
    require(trade.getAggressorSide() == trade.getTaker().getSide(),
        "aggressor side must equal taker side");
  }

  private static void validateTerminal(OrderTerminal terminal, boolean expired) {
    validateParticipant(terminal.getOrderId(), terminal.getAccountId());
    validateInstrument(
        terminal.getInstrument().getVenueMic(), terminal.getInstrument().getSymbol());
    requireKnownSide(terminal.getSide());
    require(terminal.getLeavesQuantityShares() > 0, "terminal leaves quantity must be positive");
    final boolean validReason = switch (terminal.getReason()) {
      case CANCELLATION_REASON_USER_REQUEST,
          CANCELLATION_REASON_IOC_REMAINDER,
          CANCELLATION_REASON_FOK_NOT_FILLED -> !expired;
      case CANCELLATION_REASON_SESSION_EXPIRED -> expired;
      default -> false;
    };
    require(validReason, "terminal cancellation reason is unsupported or disagrees with event type");
  }

  private static void validateLeg(TradeLeg leg, String role, long tradeQuantity) {
    validateParticipant(leg.getOrderId(), leg.getAccountId());
    requireKnownSide(leg.getSide());
    require(leg.getCumulativeQuantityShares() >= tradeQuantity,
        role + " cumulative quantity must include this trade");
    require(leg.getLeavesQuantityShares() >= 0, role + " leaves quantity must not be negative");
    require(leg.getAveragePriceUnits() > 0, role + " average price must be positive");
    if (leg.getLeavesQuantityShares() == 0) {
      require(leg.getResultingState() == TradeLegState.TRADE_LEG_STATE_FILLED,
          role + " state must be FILLED when no quantity remains");
    } else {
      require(leg.getResultingState() == TradeLegState.TRADE_LEG_STATE_PARTIALLY_FILLED,
          role + " state must be PARTIALLY_FILLED when quantity remains");
    }
  }

  private static void validateParticipant(String orderId, String accountId) {
    requireUuid(orderId, "orderId");
    requireUuid(accountId, "accountId");
  }

  private static void validateInstrument(String venueMic, String symbol) {
    require(venueMic.equals("XTAI") || venueMic.equals("ROCO"), "venueMic must be XTAI or ROCO");
    require(symbol.matches("[A-Z0-9]{1,12}"),
        "symbol must contain 1-12 uppercase letters or digits");
  }

  private static void requireKnownSide(Side side) {
    require(side == Side.SIDE_BUY || side == Side.SIDE_SELL, "side must be BUY or SELL");
  }

  private static void requireEventKey(ByteString value, String name) {
    require(
        value != null && value.size() == MatchingEventKey.BYTE_LENGTH,
        name + " must contain exactly 20 bytes");
  }

  private static void requireCanonicalHex(String value, String name) {
    require(value != null && value.matches("[0-9a-f]{64}"),
        name + " must be lowercase SHA-256 hex");
  }

  private static void requireUuid(String value, String name) {
    try {
      UUID.fromString(value);
    } catch (IllegalArgumentException invalid) {
      throw new IllegalArgumentException(name + " must be a UUID", invalid);
    }
  }

  private static void require(boolean condition, String message) {
    if (!condition) {
      throw new IllegalArgumentException(message);
    }
  }
}
