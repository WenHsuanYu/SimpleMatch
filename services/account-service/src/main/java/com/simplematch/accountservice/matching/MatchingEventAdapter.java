package com.simplematch.accountservice.matching;

import com.simplematch.accountservice.authority.OrderId;
import com.simplematch.accountservice.authority.AccountAmounts;
import com.simplematch.accountservice.authority.AccountId;
import com.simplematch.accountservice.reservation.ExecutionFill;
import com.simplematch.accountservice.reservation.MatchingAccountEffect;
import com.simplematch.accountservice.reservation.ReleaseReservationOperation;
import com.simplematch.accountservice.reservation.ReservationIdentity;
import com.simplematch.accountservice.reservation.ReservationTerms;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.proto.v1.matching.MatchingEvent;
import com.simplematch.proto.v1.matching.OrderTerminal;
import com.simplematch.proto.v1.matching.TradeExecuted;
import com.simplematch.proto.v1.matching.TradeLeg;
import com.simplematch.proto.v1.matching.TradeLegState;
import java.math.BigDecimal;
import java.util.List;

/** Adapts one validated final Matching Event into Account-owned application values. */
final class MatchingEventAdapter {
  private MatchingEventAdapter() {}

  /** Returns the complete ordered Account command represented by one final Matching Event. */
  static MatchingEventCommand adapt(FinalMatchingEventEnvelope envelope) {
    final MatchingEvent event = envelope.event();
    final List<MatchingAccountEffect> effects =
        switch (event.getEventType()) {
          case MATCHING_EVENT_TYPE_ORDER_RESTED -> List.of();
          case MATCHING_EVENT_TYPE_TRADE_EXECUTED ->
              tradeEffects(event.getTradeExecuted());
          case MATCHING_EVENT_TYPE_ORDER_CANCELLED ->
              List.of(
                  terminalEffect(
                      event.getOrderCancelled(),
                      "MATCHING_CANCELLED"));
          case MATCHING_EVENT_TYPE_ORDER_EXPIRED ->
              List.of(
                  terminalEffect(
                      event.getOrderExpired(),
                      "MATCHING_EXPIRED"));
          default -> throw new IllegalArgumentException("final Matching Event type is required");
        };
    return new MatchingEventCommand(
        new MatchingEventCommand.EventId(envelope.eventIdBytes()),
        new MatchingEventCommand.PayloadFingerprint(envelope.payloadSha256()),
        effects);
  }

  private static List<MatchingAccountEffect> tradeEffects(TradeExecuted trade) {
    return List.of(
        fillEffect(trade, trade.getMaker()),
        fillEffect(trade, trade.getTaker()));
  }

  private static MatchingAccountEffect.Fill fillEffect(TradeExecuted trade, TradeLeg leg) {
    return new MatchingAccountEffect.Fill(
        new OrderId(leg.getOrderId()),
        AccountId.parse(leg.getAccountId()),
        new ReservationTerms.InstrumentSymbol(trade.getInstrument().getSymbol()),
        new ExecutionFill.FillQuantity(trade.getQuantityShares()),
        new ExecutionFill.FillPrice(
            BigDecimal.valueOf(trade.getPriceUnits(), AccountAmounts.TWD_SCALE)),
        resultingState(leg.getResultingState()));
  }

  private static MatchingAccountEffect.Terminal terminalEffect(
      OrderTerminal terminal, String reason) {
    return new MatchingAccountEffect.Terminal(
        new OrderId(terminal.getOrderId()),
        AccountId.parse(terminal.getAccountId()),
        new ReservationTerms.InstrumentSymbol(terminal.getInstrument().getSymbol()),
        new ReleaseReservationOperation.ReleaseReason(reason));
  }

  private static MatchingAccountEffect.ResultingState resultingState(TradeLegState state) {
    return switch (state) {
      case TRADE_LEG_STATE_PARTIALLY_FILLED ->
          MatchingAccountEffect.ResultingState.PARTIALLY_FILLED;
      case TRADE_LEG_STATE_FILLED -> MatchingAccountEffect.ResultingState.FILLED;
      default -> throw new IllegalArgumentException("trade leg resulting state is required");
    };
  }
}
