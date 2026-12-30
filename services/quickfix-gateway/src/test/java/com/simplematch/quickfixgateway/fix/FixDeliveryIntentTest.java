package com.simplematch.quickfixgateway.fix;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.config.SimpleMatchUuids;
import com.simplematch.quickfixgateway.domain.OrderSide;
import org.junit.jupiter.api.Test;
import quickfix.SessionID;

/** Ensures durable FIX report intents use a supported physical partition. */
class FixDeliveryIntentTest {
  @Test
  void sourcePartitionIsBoundedByTheSupportedPhysicalRange() {
    final var identity = new FixDeliveryIdentity("e".repeat(40), 0);
    final var order = new FixOrderSnapshot(
        new FixOrderSnapshot.OrderId("O-C1"),
        new FixOrderSnapshot.ClientOrderId("C1"),
        new FixOrderSnapshot.Symbol("2330"),
        OrderSide.BUY,
        new FixOrderSnapshot.Quantity("100"));
    final var recipient = new FixDeliveryRecipient(
        SimpleMatchUuids.uuidV7(), new SessionID("FIX.4.4", "XTAI", "T123401"), order);
    final var report = FixDeliveryReport.trade(
        new FixDeliveryReport.ReportHeader("trade-id-maker", 'F', '2', ""),
        new FixDeliveryReport.FillDetails(100, 1_000_000, 1_786_410_000_123L),
        new FixDeliveryReport.OrderProgress(100, 0, 1_000_000));

    assertThat(new FixDeliveryIntent(identity, recipient, report, 4, 0, 0)
        .sourcePartition()).isEqualTo(4);
    assertThat(new FixDeliveryIntent(identity, recipient, report, 14, 0, 0)
        .sourcePartition()).isEqualTo(14);
    assertThatThrownBy(() -> new FixDeliveryIntent(identity, recipient, report, 15, 0, 0))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("final FIX delivery source position is invalid");
    assertThatThrownBy(() -> new FixDeliveryIntent(identity, recipient, report, -1, 0, 0))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("final FIX delivery source position is invalid");
  }
}
