package com.simplematch.quickfixgateway.fix;

import static org.assertj.core.api.Assertions.assertThat;

import com.simplematch.quickfixgateway.domain.OrderSide;
import com.simplematch.quickfixgateway.domain.OrderType;
import com.simplematch.quickfixgateway.domain.TimeInForce;
import com.simplematch.quickfixgateway.wal.FixSessionIdentity;
import com.simplematch.quickfixgateway.wal.WalCommand;
import com.simplematch.quickfixgateway.wal.WalMetadata;
import com.simplematch.quickfixgateway.wal.WalOrderReference;
import com.simplematch.quickfixgateway.wal.WalOrderTerms;
import com.simplematch.quickfixgateway.wal.WalRecord;
import org.junit.jupiter.api.Test;
import quickfix.SessionID;

class OrderSessionRegistryTest {
  private static final SessionID SESSION_ID =
      new SessionID("FIX.4.4", "XTAI", "T123402");
  private static final String CANONICAL_ORDER_ID = "c3029615-1f89-35b0-9e97-a3e8876eff6a";

  @Test
  void acceptedOrderStateComposesTheExistingFixOrderSnapshot() {
    final OrderSessionRegistry registry = new OrderSessionRegistry();

    registry.registerAcceptedOrder(CANONICAL_ORDER_ID, SESSION_ID, newOrderRecord(), 'A');

    final OrderSessionState state = registry.find(CANONICAL_ORDER_ID).orElseThrow();
    assertThat(state.order())
        .isEqualTo(
            new FixOrderSnapshot(
                new FixOrderSnapshot.OrderId("O-C1"),
                new FixOrderSnapshot.ClientOrderId("C1"),
                new FixOrderSnapshot.Symbol("AAPL"),
                OrderSide.BUY,
                new FixOrderSnapshot.Quantity("10")));
    assertThat(state.orderId()).isEqualTo("O-C1");
    assertThat(state.clOrdId()).isEqualTo("C1");
    assertThat(state.symbol()).isEqualTo("AAPL");
    assertThat(state.quantity()).isEqualTo("10");
  }

  @Test
  void sessionScopedCanonicalLookupDoesNotReturnAnotherSessionsOrder() {
    final OrderSessionRegistry registry = new OrderSessionRegistry();
    final WalRecord accepted = newOrderRecord();
    registry.registerAcceptedOrder(CANONICAL_ORDER_ID, SESSION_ID, accepted, 'A');
    final SessionID otherSession = new SessionID("FIX.4.4", "XTAI", "T123403");

    assertThat(registry.find(SESSION_ID, CANONICAL_ORDER_ID)).hasValueSatisfying(
        state -> assertThat(state.accountId()).isEqualTo(accepted.accountId()));
    assertThat(registry.find(otherSession, CANONICAL_ORDER_ID)).isEmpty();
    assertThat(registry.find("O-C1")).isEmpty();
  }

  private WalRecord newOrderRecord() {
    return new WalRecord(
        new WalMetadata("cmd-1", 1L, "quickfix-gateway"),
        new FixSessionIdentity("T123402", "XTAI", "FIX.4.4:XTAI->T123402"),
        new WalOrderReference("O-C1", "C1", "", "ACC-1", "1234"),
        new WalCommand.NewOrder(
            new WalOrderTerms(
                "AAPL",
                OrderSide.BUY,
                "10",
                "100",
                OrderType.LIMIT,
                TimeInForce.ROD)));
  }

}
