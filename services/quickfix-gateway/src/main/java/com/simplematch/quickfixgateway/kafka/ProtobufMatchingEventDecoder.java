package com.simplematch.quickfixgateway.kafka;

import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.proto.v1.Side;
import com.simplematch.proto.v1.matching.MatchingEvent;
import com.simplematch.proto.v1.matching.OrderRested;
import com.simplematch.proto.v1.matching.OrderTerminal;
import com.simplematch.proto.v1.matching.TradeExecuted;
import com.simplematch.proto.v1.matching.TradeLeg;
import com.simplematch.proto.v1.matching.TradeLegState;
import com.simplematch.quickfixgateway.domain.OrderSide;
import com.simplematch.quickfixgateway.matching.FinalMatchingEvent;
import com.simplematch.quickfixgateway.matching.FinalMatchingEventDelivery;
import java.util.Objects;

/**
 * Edge adapter decoding validated Protobuf final Matching Event envelopes into Gateway domain
 * delivery records at the Kafka seam.
 */
public final class ProtobufMatchingEventDecoder {
  private ProtobufMatchingEventDecoder() {}

  /** Decodes one validated {@link FinalMatchingEventEnvelope} into a Protobuf-free delivery. */
  public static FinalMatchingEventDelivery fromEnvelope(FinalMatchingEventEnvelope envelope) {
    Objects.requireNonNull(envelope, "envelope");
    final MatchingEvent event = envelope.event();
    final FinalMatchingEvent decoded = decodeEvent(envelope.eventIdHex(), event);
    return new FinalMatchingEventDelivery(
        event.getPartitionId(),
        new FinalMatchingEventDelivery.InboxEvidence(
            envelope.eventIdBytes(), envelope.payloadSha256(), envelope.rawValue()),
        decoded);
  }

  private static FinalMatchingEvent decodeEvent(String eventIdHex, MatchingEvent event) {
    return switch (event.getEventType()) {
      case MATCHING_EVENT_TYPE_ORDER_RESTED -> decodeRested(eventIdHex, event.getOrderRested());
      case MATCHING_EVENT_TYPE_TRADE_EXECUTED -> decodeTrade(eventIdHex, event.getTradeExecuted());
      case MATCHING_EVENT_TYPE_ORDER_CANCELLED ->
          decodeCancelled(eventIdHex, event.getOrderCancelled());
      case MATCHING_EVENT_TYPE_ORDER_EXPIRED ->
          decodeExpired(eventIdHex, event.getOrderExpired());
      case MATCHING_EVENT_TYPE_UNSPECIFIED, UNRECOGNIZED ->
          throw new IllegalArgumentException("final Matching Event type is required");
    };
  }

  private static FinalMatchingEvent.OrderRested decodeRested(
      String eventIdHex, OrderRested rested) {
    return new FinalMatchingEvent.OrderRested(
        eventIdHex,
        new FinalMatchingEvent.OrderIdentity(
            rested.getOrderId(),
            rested.getAccountId(),
            rested.getInstrument().getSymbol(),
            decodeSide(rested.getSide())),
        rested.getLeavesQuantityShares());
  }

  private static FinalMatchingEvent.TradeExecuted decodeTrade(
      String eventIdHex, TradeExecuted trade) {
    final var fill = new FinalMatchingEvent.TradeFill(
        eventIdHex,
        trade.getInstrument().getSymbol(),
        trade.getQuantityShares(),
        trade.getPriceUnits(),
        trade.getExecutedAtUnixMs());
    return new FinalMatchingEvent.TradeExecuted(
        eventIdHex,
        fill,
        decodeTradeLeg(trade.getMaker()),
        decodeTradeLeg(trade.getTaker()));
  }

  private static FinalMatchingEvent.TradeLeg decodeTradeLeg(TradeLeg leg) {
    return new FinalMatchingEvent.TradeLeg(
        new FinalMatchingEvent.LegIdentity(
            leg.getOrderId(), leg.getAccountId(), decodeSide(leg.getSide())),
        new FinalMatchingEvent.FillState(
            leg.getCumulativeQuantityShares(),
            leg.getLeavesQuantityShares(),
            leg.getAveragePriceUnits(),
            decodeTradeLegState(leg.getResultingState())));
  }

  private static FinalMatchingEvent.OrderCancelled decodeCancelled(
      String eventIdHex, OrderTerminal terminal) {
    return new FinalMatchingEvent.OrderCancelled(
        eventIdHex,
        new FinalMatchingEvent.OrderIdentity(
            terminal.getOrderId(),
            terminal.getAccountId(),
            terminal.getInstrument().getSymbol(),
            decodeSide(terminal.getSide())),
        terminal.getLeavesQuantityShares(),
        terminal.getReason().name());
  }

  private static FinalMatchingEvent.OrderExpired decodeExpired(
      String eventIdHex, OrderTerminal terminal) {
    return new FinalMatchingEvent.OrderExpired(
        eventIdHex,
        new FinalMatchingEvent.OrderIdentity(
            terminal.getOrderId(),
            terminal.getAccountId(),
            terminal.getInstrument().getSymbol(),
            decodeSide(terminal.getSide())),
        terminal.getLeavesQuantityShares(),
        terminal.getReason().name());
  }

  private static OrderSide decodeSide(Side side) {
    return switch (side) {
      case SIDE_BUY -> OrderSide.BUY;
      case SIDE_SELL -> OrderSide.SELL;
      case SIDE_UNSPECIFIED, UNRECOGNIZED ->
          throw new IllegalArgumentException("final Matching Event side is required");
    };
  }

  private static FinalMatchingEvent.TradeLegState decodeTradeLegState(TradeLegState state) {
    return switch (state) {
      case TRADE_LEG_STATE_PARTIALLY_FILLED ->
          FinalMatchingEvent.TradeLegState.PARTIALLY_FILLED;
      case TRADE_LEG_STATE_FILLED -> FinalMatchingEvent.TradeLegState.FILLED;
      case TRADE_LEG_STATE_UNSPECIFIED, UNRECOGNIZED ->
          throw new IllegalArgumentException("validated trade leg state is required");
    };
  }
}
