package com.simplematch.quickfixgateway.matching;

import com.simplematch.contracts.DeterministicTextIdentity;
import com.simplematch.quickfixgateway.domain.OrderSide;
import com.simplematch.quickfixgateway.fix.FixDeliveryIdentity;
import com.simplematch.quickfixgateway.fix.FixDeliveryIntent;
import com.simplematch.quickfixgateway.fix.FixDeliveryRecipient;
import com.simplematch.quickfixgateway.fix.FixDeliveryReport;
import com.simplematch.quickfixgateway.fix.FixDeliveryReport.FillDetails;
import com.simplematch.quickfixgateway.fix.FixDeliveryReport.OrderProgress;
import com.simplematch.quickfixgateway.fix.FixDeliveryReport.ReportHeader;
import com.simplematch.quickfixgateway.fix.OrderSessionRegistry;
import com.simplematch.quickfixgateway.fix.OrderSessionState;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/** Maps decoded final Matching Event facts to all required durable client-report intents. */
public final class FixDeliveryPlanner {
  private static final String LIFECYCLE_EXEC_NAMESPACE = "simplematch.fix-lifecycle-exec-v1";

  private final OrderSessionRegistry orderSessionRegistry;

  /** Creates a planner that resolves each final-event order to its originating FIX session. */
  public FixDeliveryPlanner(OrderSessionRegistry orderSessionRegistry) {
    this.orderSessionRegistry =
        Objects.requireNonNull(orderSessionRegistry, "orderSessionRegistry");
  }

  /** Plans every client-visible report required by one decoded final Matching Event. */
  public List<FixDeliveryIntent> planDeliveries(
      FinalMatchingEvent event,
      int kafkaPartition,
      long kafkaOffset,
      long createdAtUnixMs) {
    Objects.requireNonNull(event, "event");
    final var source = new DeliverySource(event, kafkaPartition, kafkaOffset, createdAtUnixMs);
    return switch (event) {
      case FinalMatchingEvent.OrderRested rested -> List.of(rested(source, rested));
      case FinalMatchingEvent.TradeExecuted trade ->
          List.of(
              tradeLeg(source, trade, trade.maker(), TradeRole.MAKER),
              tradeLeg(source, trade, trade.taker(), TradeRole.TAKER));
      case FinalMatchingEvent.OrderCancelled cancelled ->
          List.of(terminal(source, cancelled, '4', '4'));
      case FinalMatchingEvent.OrderExpired expired ->
          List.of(terminal(source, expired, 'C', 'C'));
    };
  }

  private FixDeliveryIntent rested(
      DeliverySource source, FinalMatchingEvent.OrderRested rested) {
    final OrderSessionState state =
        stateFor(rested.orderId(), rested.accountId(), rested.symbol(), rested.side());
    final long orderQuantity = quantity(state);
    final long cumulative = cumulative(orderQuantity, rested.leavesQuantityShares());
    return source.intent(
        state,
        rested.orderId(),
        0,
        FixDeliveryReport.lifecycle(
            new ReportHeader(lifecycleExecutionId(rested, rested.orderId()), '0', '0', ""),
            new OrderProgress(cumulative, rested.leavesQuantityShares(), 0)));
  }

  private FixDeliveryIntent tradeLeg(
      DeliverySource source,
      FinalMatchingEvent.TradeExecuted trade,
      FinalMatchingEvent.TradeLeg leg,
      TradeRole role) {
    final OrderSessionState state =
        stateFor(leg.orderId(), leg.accountId(), trade.symbol(), leg.side());
    final long orderQuantity = quantity(state);
    requireLifecycleQuantities(
        orderQuantity, leg.cumulativeQuantityShares(), leg.leavesQuantityShares());
    final char status =
        switch (leg.resultingState()) {
          case FILLED -> '2';
          case PARTIALLY_FILLED -> '1';
        };
    return source.intent(
        state,
        leg.orderId(),
        role.deliveryIndex,
        FixDeliveryReport.trade(
            new ReportHeader(trade.tradeIdHex() + "-" + role.label, 'F', status, ""),
            new FillDetails(trade.quantityShares(), trade.priceUnits(), trade.executedAtUnixMs()),
            new OrderProgress(
                leg.cumulativeQuantityShares(),
                leg.leavesQuantityShares(),
                leg.averagePriceUnits())));
  }

  private FixDeliveryIntent terminal(
      DeliverySource source,
      FinalMatchingEvent.TerminalEvent terminal,
      char executionType,
      char orderStatus) {
    final OrderSessionState state =
        stateFor(terminal.orderId(), terminal.accountId(), terminal.symbol(), terminal.side());
    final long orderQuantity = quantity(state);
    final long cumulative = cumulative(orderQuantity, terminal.leavesQuantityShares());
    return source.intent(
        state,
        terminal.orderId(),
        0,
        FixDeliveryReport.lifecycle(
            new ReportHeader(
                lifecycleExecutionId(terminal, terminal.orderId()),
                executionType,
                orderStatus,
                terminal.reason()),
            new OrderProgress(cumulative, terminal.leavesQuantityShares(), 0)));
  }

  private enum TradeRole {
    MAKER("maker", 0),
    TAKER("taker", 1);

    private final String label;
    private final int deliveryIndex;

    TradeRole(String label, int deliveryIndex) {
      this.label = label;
      this.deliveryIndex = deliveryIndex;
    }
  }

  /** Source identity and position shared by every delivery from one event. */
  private record DeliverySource(
      FinalMatchingEvent event, int partition, long offset, long createdAtUnixMs) {
    FixDeliveryIntent intent(
        OrderSessionState state, String orderId, int deliveryIndex, FixDeliveryReport report) {
      return new FixDeliveryIntent(
          new FixDeliveryIdentity(event.eventIdHex(), deliveryIndex),
          new FixDeliveryRecipient(UUID.fromString(orderId), state.sessionId(), state.order()),
          report,
          partition,
          offset,
          createdAtUnixMs);
    }
  }

  private OrderSessionState stateFor(
      String orderId,
      String accountId,
      String symbol,
      OrderSide side) {
    final OrderSessionState state =
        orderSessionRegistry
            .find(orderId)
            .orElseThrow(
                () -> new IllegalStateException("final Matching Event has no owning FIX session"));
    if (!state.accountId().equals(accountId)
        || !state.symbol().equals(symbol)
        || state.side() != side) {
      throw new IllegalArgumentException(
          "final Matching Event does not match the owning FIX order");
    }
    return state;
  }

  private long quantity(OrderSessionState state) {
    return state.order().quantity().shares();
  }

  private long cumulative(long orderQuantity, long leavesQuantity) {
    if (leavesQuantity < 0 || leavesQuantity > orderQuantity) {
      throw new IllegalArgumentException(
          "final Matching Event leaves quantity exceeds the FIX order");
    }
    return orderQuantity - leavesQuantity;
  }

  private void requireLifecycleQuantities(long orderQuantity, long cumulative, long leaves) {
    if (cumulative < 0
        || leaves < 0
        || cumulative > orderQuantity
        || leaves != orderQuantity - cumulative) {
      throw new IllegalArgumentException(
          "final Matching Event quantities do not match the FIX order");
    }
  }

  private String lifecycleExecutionId(FinalMatchingEvent event, String orderId) {
    return HexFormat.of()
        .formatHex(
            DeterministicTextIdentity.sha256(
                LIFECYCLE_EXEC_NAMESPACE,
                event.eventIdHex(),
                orderId,
                event.lifecycleEventType()));
  }
}
