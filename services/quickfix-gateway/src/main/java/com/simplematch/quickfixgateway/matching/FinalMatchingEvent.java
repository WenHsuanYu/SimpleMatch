package com.simplematch.quickfixgateway.matching;

import com.simplematch.quickfixgateway.domain.OrderSide;
import java.util.Objects;

/** Decoded, immutable domain facts of a final Matching Event for Gateway FIX delivery planning. */
public sealed interface FinalMatchingEvent
    permits FinalMatchingEvent.OrderRested,
        FinalMatchingEvent.TradeExecuted,
        FinalMatchingEvent.TerminalEvent {

  /** Stable 64-character lowercase hex event identity. */
  String eventIdHex();

  /** Stable event-type token preserved for deterministic lifecycle FIX ExecID derivation. */
  default String lifecycleEventType() {
    return switch (this) {
      case OrderRested ignored -> "MATCHING_EVENT_TYPE_ORDER_RESTED";
      case TradeExecuted ignored -> "MATCHING_EVENT_TYPE_TRADE_EXECUTED";
      case OrderCancelled ignored -> "MATCHING_EVENT_TYPE_ORDER_CANCELLED";
      case OrderExpired ignored -> "MATCHING_EVENT_TYPE_ORDER_EXPIRED";
    };
  }

  /** Resulting fill state for one side of a trade execution. */
  enum TradeLegState {
    PARTIALLY_FILLED,
    FILLED
  }

  /** Shared validated order identity carried by resting and terminal Matching events. */
  record OrderIdentity(String orderId, String accountId, String symbol, OrderSide side) {
    public OrderIdentity {
      requireText(orderId, "orderId");
      requireText(accountId, "accountId");
      requireText(symbol, "symbol");
      Objects.requireNonNull(side, "side");
    }
  }

  /** Validated order and side identity for one trade execution leg. */
  record LegIdentity(String orderId, String accountId, OrderSide side) {
    public LegIdentity {
      requireText(orderId, "orderId");
      requireText(accountId, "accountId");
      Objects.requireNonNull(side, "side");
    }
  }

  /** Resulting cumulative/remaining quantities, average price, and state of one trade leg. */
  record FillState(
      long cumulativeQuantityShares,
      long leavesQuantityShares,
      long averagePriceUnits,
      TradeLegState resultingState) {
    public FillState {
      Objects.requireNonNull(resultingState, "resultingState");
    }
  }

  /** Trade-level execution identity, instrument, fill price/quantity, and UTC timestamp. */
  record TradeFill(
      String tradeIdHex,
      String symbol,
      long quantityShares,
      long priceUnits,
      long executedAtUnixMs) {
    public TradeFill {
      requireText(tradeIdHex, "tradeIdHex");
      requireText(symbol, "symbol");
      if (executedAtUnixMs < 0) {
        throw new IllegalArgumentException("executedAtUnixMs must not be negative");
      }
    }
  }

  /** Shared domain facts for terminal order events (cancelled or expired). */
  sealed interface TerminalEvent extends FinalMatchingEvent
      permits OrderCancelled, OrderExpired {
    OrderIdentity order();

    long leavesQuantityShares();

    String reason();

    default String orderId() {
      return order().orderId();
    }

    default String accountId() {
      return order().accountId();
    }

    default String symbol() {
      return order().symbol();
    }

    default OrderSide side() {
      return order().side();
    }
  }

  /** Order rested on the matching book. */
  record OrderRested(String eventIdHex, OrderIdentity order, long leavesQuantityShares)
      implements FinalMatchingEvent {
    public OrderRested {
      requireText(eventIdHex, "eventIdHex");
      Objects.requireNonNull(order, "order");
    }

    public String orderId() {
      return order.orderId();
    }

    public String accountId() {
      return order.accountId();
    }

    public String symbol() {
      return order.symbol();
    }

    public OrderSide side() {
      return order.side();
    }
  }

  /** One maker or taker leg of a trade execution. */
  record TradeLeg(LegIdentity identity, FillState fillState) {
    public TradeLeg {
      Objects.requireNonNull(identity, "identity");
      Objects.requireNonNull(fillState, "fillState");
    }

    public String orderId() {
      return identity.orderId();
    }

    public String accountId() {
      return identity.accountId();
    }

    public OrderSide side() {
      return identity.side();
    }

    public long cumulativeQuantityShares() {
      return fillState.cumulativeQuantityShares();
    }

    public long leavesQuantityShares() {
      return fillState.leavesQuantityShares();
    }

    public long averagePriceUnits() {
      return fillState.averagePriceUnits();
    }

    public TradeLegState resultingState() {
      return fillState.resultingState();
    }
  }

  /** Executed trade between a maker and taker leg. */
  record TradeExecuted(String eventIdHex, TradeFill fill, TradeLeg maker, TradeLeg taker)
      implements FinalMatchingEvent {
    public TradeExecuted {
      requireText(eventIdHex, "eventIdHex");
      Objects.requireNonNull(fill, "fill");
      Objects.requireNonNull(maker, "maker");
      Objects.requireNonNull(taker, "taker");
    }

    public String tradeIdHex() {
      return fill.tradeIdHex();
    }

    public String symbol() {
      return fill.symbol();
    }

    public long quantityShares() {
      return fill.quantityShares();
    }

    public long priceUnits() {
      return fill.priceUnits();
    }

    public long executedAtUnixMs() {
      return fill.executedAtUnixMs();
    }
  }

  /** Order cancelled by explicit request or IOC/FOK remainder rule. */
  record OrderCancelled(
      String eventIdHex, OrderIdentity order, long leavesQuantityShares, String reason)
      implements TerminalEvent {
    public OrderCancelled {
      requireText(eventIdHex, "eventIdHex");
      Objects.requireNonNull(order, "order");
      Objects.requireNonNull(reason, "reason");
    }
  }

  /** Order expired at trading-session end. */
  record OrderExpired(
      String eventIdHex, OrderIdentity order, long leavesQuantityShares, String reason)
      implements TerminalEvent {
    public OrderExpired {
      requireText(eventIdHex, "eventIdHex");
      Objects.requireNonNull(order, "order");
      Objects.requireNonNull(reason, "reason");
    }
  }

  private static void requireText(String value, String name) {
    if (value == null || value.isBlank()) {
      throw new IllegalArgumentException(name + " is required");
    }
  }
}
