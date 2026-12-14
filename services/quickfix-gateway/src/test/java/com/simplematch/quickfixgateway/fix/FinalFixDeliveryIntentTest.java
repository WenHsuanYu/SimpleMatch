package com.simplematch.quickfixgateway.fix;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.contracts.common.v2.Side;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import quickfix.SessionID;

/** Ensures durable FIX report intents cannot adopt a retired Matching partition. */
class FinalFixDeliveryIntentTest {
  @Test
  void sourcePartitionIsBoundedByTheCurrentFiveOwnerTopology() {
    final var identity = new FinalFixDeliveryIdentity("d".repeat(64), "e".repeat(64), 0);
    final var order = new FixOrderSnapshot(
        new FixOrderSnapshot.OrderId("O-C1"),
        new FixOrderSnapshot.ClientOrderId("C1"),
        new FixOrderSnapshot.Symbol("2330"),
        Side.SIDE_BUY,
        new FixOrderSnapshot.Quantity("100"));
    final var recipient = new FinalFixDeliveryRecipient(
        UUID.randomUUID(), new SessionID("FIX.4.4", "SIMPLEMATCH", "CLIENT"), order);
    final var report = new FinalFixDeliveryReport(
        "trade-id-maker", 'F', '2', 100, 1_000_000, 100, 0, 1_000_000, "");

    assertThat(new FinalFixDeliveryIntent(identity, recipient, report, 4, 0, 0)
        .sourcePartition()).isEqualTo(4);
    assertThatThrownBy(() -> new FinalFixDeliveryIntent(identity, recipient, report, 5, 0, 0))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("final FIX delivery source position is invalid");
  }
}
