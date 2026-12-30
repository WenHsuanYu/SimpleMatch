package com.simplematch.quickfixgateway.wal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

import com.simplematch.contracts.v2.VenueMic;
import com.simplematch.quickfixgateway.domain.OrderSide;
import com.simplematch.quickfixgateway.domain.OrderType;
import com.simplematch.quickfixgateway.domain.TimeInForce;
import com.simplematch.quickfixgateway.fix.OrderSessionRegistry;
import com.simplematch.quickfixgateway.risk.RiskCommandSubmitter;
import com.simplematch.quickfixgateway.risk.RiskReconciliationClient;
import com.simplematch.quickfixgateway.risk.RiskSubmissionClient;
import java.time.Instant;
import java.time.LocalDate;
import org.junit.jupiter.api.Test;
import quickfix.SessionID;

/** Verifies WAL recovery restores the canonical order identity used by final Matching Events. */
class WalReplayCanonicalOrderIdentityIntegrationTest {
  private static final String FIX_ORDER_ID = "O-C1";
  private static final LocalDate TRADING_DAY = LocalDate.of(1970, 1, 1);
  private static final String ACCOUNT_ID = "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c13";
  private static final SessionID QUALIFIED_SESSION =
      new SessionID("FIX.4.4", "XTAI", "T123402");

  @Test
  void acceptedWalReplayRestoresCanonicalOrderSessionCorrelation() throws Exception {
    try (DurableIntentStore wal =
        new IntentStoreTestDatabase().open(TRADING_DAY, VenueMic.XTAI)) {
      final var entry = wal.claim(newOrder(), Instant.ofEpochMilli(1)).entry();
      wal.recordOutcome(entry.record().recordId(), WalRecoveryState.ACCEPTED, "", "");
      final RiskSubmissionClient risk = mock(RiskSubmissionClient.class);
      final RiskReconciliationClient reconciliation = mock(RiskReconciliationClient.class);
      final OrderSessionRegistry registry = new OrderSessionRegistry();
      final DurableIntentReplayService replay =
          new DurableIntentReplayService(
              wal,
              new RiskCommandSubmitter(risk),
              reconciliation,
              registry);

      assertThat(replay.replayAll()).isEqualTo(1);

      verifyNoInteractions(risk, reconciliation);
      final String canonicalOrderId = entry.canonicalOrderId();
      assertThat(canonicalOrderId).isEqualTo(entry.record().recordId());
      assertThat(registry.find(canonicalOrderId))
          .hasValueSatisfying(
              state -> {
                assertThat(state.sessionId())
                    .isEqualTo(QUALIFIED_SESSION);
                assertThat(state.orderId()).isEqualTo(FIX_ORDER_ID);
                assertThat(state.clOrdId()).isEqualTo("C1");
              });
      assertThat(registry.find(QUALIFIED_SESSION, canonicalOrderId)).isPresent();
      assertThat(
              registry.find(
                  new SessionID("FIX.4.4", "XTAI", "T123401"), canonicalOrderId))
          .isEmpty();
    }
  }

  private FixCommandIntent newOrder() {
    return new FixCommandIntent(
        new FixSessionIdentity("T123402", "XTAI", QUALIFIED_SESSION.toString()),
        new WalOrderReference(FIX_ORDER_ID, "C1", "", ACCOUNT_ID, "1234"),
        new WalCommand.NewOrder(
            new WalOrderTerms(
                "2330",
                OrderSide.BUY,
                "10",
                "100",
                OrderType.LIMIT,
                TimeInForce.ROD)));
  }
}
