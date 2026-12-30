package com.simplematch.quickfixgateway.matching;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.contracts.DeterministicTextIdentity;
import com.simplematch.quickfixgateway.domain.OrderSide;
import com.simplematch.quickfixgateway.fix.DeliveryExecutionReportMapper;
import com.simplematch.quickfixgateway.fix.FixDeliveryIntent;
import com.simplematch.quickfixgateway.fix.OrderSessionRegistry;
import com.simplematch.quickfixgateway.fix.QuickFixIngressTestFixture;
import java.util.HexFormat;
import java.util.List;
import org.junit.jupiter.api.Test;
import quickfix.SessionID;
import quickfix.field.TransactTime;

/** Verifies FIX delivery planning directly over the Protobuf-free FinalMatchingEvent model. */
class FixDeliveryPlannerTest {
  private static final SessionID SESSION = new SessionID("FIX.4.4", "XTAI", "T123401");
  private static final String EVENT_ID = "a".repeat(40);
  private static final String TRADE_ID = "b".repeat(40);
  private static final String MAKER_ORDER_ID = "0198a001-0000-7000-8000-000000000011";
  private static final String TAKER_ORDER_ID = "0198a001-0000-7000-8000-000000000012";
  private static final String MAKER_ACCOUNT_ID = "0198a001-0000-7000-8000-0000000000aa";
  private static final String TAKER_ACCOUNT_ID = "0198a001-0000-7000-8000-0000000000bb";

  @Test
  void plansRestedOrderWithDeterministicLifecycleExecutionId() {
    final var registry = new OrderSessionRegistry();
    QuickFixIngressTestFixture.registerBuyOrder(
        registry,
        SESSION,
        new QuickFixIngressTestFixture.AcceptedOrder(
            TAKER_ORDER_ID, "C1", TAKER_ACCOUNT_ID, "2330", "100"));
    final var planner = new FixDeliveryPlanner(registry);
    final var event = new FinalMatchingEvent.OrderRested(
        EVENT_ID,
        new FinalMatchingEvent.OrderIdentity(TAKER_ORDER_ID, TAKER_ACCOUNT_ID, "2330", OrderSide.BUY),
        70L);

    final List<FixDeliveryIntent> intents = planner.planDeliveries(event, 0, 5L, 1_000L);

    final String expectedExecId = HexFormat.of().formatHex(DeterministicTextIdentity.sha256(
        "simplematch.fix-lifecycle-exec-v1", EVENT_ID, TAKER_ORDER_ID,
        "MATCHING_EVENT_TYPE_ORDER_RESTED"));
    assertThat(intents).singleElement().satisfies(intent -> {
      assertThat(intent.report().executionId()).isEqualTo(expectedExecId);
      assertThat(intent.report().executionType()).isEqualTo('0');
      assertThat(intent.report().orderStatus()).isEqualTo('0');
      assertThat(intent.report().cumulativeQuantity()).isEqualTo(30L);
      assertThat(intent.report().leavesQuantity()).isEqualTo(70L);
      assertThat(intent.sourcePartition()).isZero();
      assertThat(intent.sourceOffset()).isEqualTo(5L);
    });
  }

  @Test
  void plansMakerAndTakerTradeLegsWithDistinctFillStates() throws Exception {
    final var registry = new OrderSessionRegistry();
    QuickFixIngressTestFixture.registerSellOrder(
        registry,
        SESSION,
        new QuickFixIngressTestFixture.AcceptedOrder(
            MAKER_ORDER_ID, "M1", MAKER_ACCOUNT_ID, "2330", "100"));
    QuickFixIngressTestFixture.registerBuyOrder(
        registry,
        SESSION,
        new QuickFixIngressTestFixture.AcceptedOrder(
            TAKER_ORDER_ID, "T1", TAKER_ACCOUNT_ID, "2330", "100"));
    final var planner = new FixDeliveryPlanner(registry);
    final long executedAtUnixMs = 1_786_410_000_123L;
    final var event = new FinalMatchingEvent.TradeExecuted(
        EVENT_ID,
        new FinalMatchingEvent.TradeFill(TRADE_ID, "2330", 40L, 1_000_000L, executedAtUnixMs),
        new FinalMatchingEvent.TradeLeg(
            new FinalMatchingEvent.LegIdentity(MAKER_ORDER_ID, MAKER_ACCOUNT_ID, OrderSide.SELL),
            new FinalMatchingEvent.FillState(
                100L, 0L, 1_000_000L, FinalMatchingEvent.TradeLegState.FILLED)),
        new FinalMatchingEvent.TradeLeg(
            new FinalMatchingEvent.LegIdentity(TAKER_ORDER_ID, TAKER_ACCOUNT_ID, OrderSide.BUY),
            new FinalMatchingEvent.FillState(
                40L, 60L, 1_000_000L, FinalMatchingEvent.TradeLegState.PARTIALLY_FILLED)));

    final List<FixDeliveryIntent> intents = planner.planDeliveries(event, 1, 9L, 2_000L);

    assertThat(intents).hasSize(2);
    assertThat(intents.get(0).identity().deliveryIndex()).isZero();
    assertThat(intents.get(0).report().executionId()).isEqualTo(TRADE_ID + "-maker");
    assertThat(intents.get(0).report().executionType()).isEqualTo('F');
    assertThat(intents.get(0).report().orderStatus()).isEqualTo('2');
    assertThat(intents.get(0).report().transactTimeUnixMs()).contains(executedAtUnixMs);
    assertThat(intents.get(1).identity().deliveryIndex()).isEqualTo(1);
    assertThat(intents.get(1).report().executionId()).isEqualTo(TRADE_ID + "-taker");
    assertThat(intents.get(1).report().executionType()).isEqualTo('F');
    assertThat(intents.get(1).report().orderStatus()).isEqualTo('1');
    assertThat(intents.get(1).report().transactTimeUnixMs()).contains(executedAtUnixMs);
    final var rendered = new DeliveryExecutionReportMapper().render(intents.get(0));
    assertThat(rendered.getString(TransactTime.FIELD)).isEqualTo("20260811-01:00:00.123");
  }

  @Test
  void plansCancelledAndExpiredTerminalEventsWithReasonAndStatus() {
    final var registry = new OrderSessionRegistry();
    QuickFixIngressTestFixture.registerBuyOrder(
        registry,
        SESSION,
        new QuickFixIngressTestFixture.AcceptedOrder(
            TAKER_ORDER_ID, "C1", TAKER_ACCOUNT_ID, "2330", "100"));
    final var planner = new FixDeliveryPlanner(registry);

    final var order = new FinalMatchingEvent.OrderIdentity(
        TAKER_ORDER_ID, TAKER_ACCOUNT_ID, "2330", OrderSide.BUY);
    final var cancelled = planner.planDeliveries(new FinalMatchingEvent.OrderCancelled(
        EVENT_ID, order, 40L, "CANCELLATION_REASON_IOC_REMAINDER"),
    0, 10L, 3_000L);
    final var expired = planner.planDeliveries(new FinalMatchingEvent.OrderExpired(
        EVENT_ID, order, 100L, "CANCELLATION_REASON_SESSION_EXPIRED"),
    0, 11L, 4_000L);

    assertThat(cancelled).singleElement().satisfies(intent -> {
      assertThat(intent.report().executionType()).isEqualTo('4');
      assertThat(intent.report().orderStatus()).isEqualTo('4');
      assertThat(intent.report().cumulativeQuantity()).isEqualTo(60L);
      assertThat(intent.report().leavesQuantity()).isEqualTo(40L);
      assertThat(intent.report().text()).isEqualTo("CANCELLATION_REASON_IOC_REMAINDER");
    });
    assertThat(expired).singleElement().satisfies(intent -> {
      assertThat(intent.report().executionType()).isEqualTo('C');
      assertThat(intent.report().orderStatus()).isEqualTo('C');
      assertThat(intent.report().cumulativeQuantity()).isZero();
      assertThat(intent.report().leavesQuantity()).isEqualTo(100L);
      assertThat(intent.report().text()).isEqualTo("CANCELLATION_REASON_SESSION_EXPIRED");
    });
  }

  @Test
  void rejectsMismatchedSideOrUnknownSessionOrImpossibleQuantities() {
    final var registry = new OrderSessionRegistry();
    QuickFixIngressTestFixture.registerBuyOrder(
        registry,
        SESSION,
        new QuickFixIngressTestFixture.AcceptedOrder(
            TAKER_ORDER_ID, "C1", TAKER_ACCOUNT_ID, "2330", "100"));
    final var planner = new FixDeliveryPlanner(registry);

    assertThatThrownBy(() -> planner.planDeliveries(new FinalMatchingEvent.OrderRested(
        EVENT_ID,
        new FinalMatchingEvent.OrderIdentity(
            MAKER_ORDER_ID, MAKER_ACCOUNT_ID, "2330", OrderSide.SELL),
        100L),
    0, 1L, 1L))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("no owning FIX session");

    assertThatThrownBy(() -> planner.planDeliveries(new FinalMatchingEvent.OrderRested(
        EVENT_ID,
        new FinalMatchingEvent.OrderIdentity(
            TAKER_ORDER_ID, TAKER_ACCOUNT_ID, "2330", OrderSide.SELL),
        100L),
    0, 1L, 1L))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("does not match the owning FIX order");

    assertThatThrownBy(() -> planner.planDeliveries(new FinalMatchingEvent.OrderRested(
        EVENT_ID,
        new FinalMatchingEvent.OrderIdentity(
            TAKER_ORDER_ID, TAKER_ACCOUNT_ID, "2330", OrderSide.BUY),
        101L),
    0, 1L, 1L))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("leaves quantity exceeds");
  }
}
