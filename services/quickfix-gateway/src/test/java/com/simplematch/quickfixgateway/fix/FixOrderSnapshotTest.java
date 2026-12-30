package com.simplematch.quickfixgateway.fix;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.config.SimpleMatchUuids;
import com.simplematch.quickfixgateway.domain.OrderSide;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import quickfix.SessionID;

class FixOrderSnapshotTest {
  @ParameterizedTest
  @ValueSource(strings = {"", "abc", "0", "-1", "1.5", "9223372036854775808"})
  void durableRecipientRejectsAbsentFractionalOrOutOfRangeShares(String quantity) {
    final FixOrderSnapshot order = new FixOrderSnapshot(
        new FixOrderSnapshot.OrderId("O-C1"), new FixOrderSnapshot.ClientOrderId("C1"),
        new FixOrderSnapshot.Symbol("2330"), OrderSide.BUY,
        new FixOrderSnapshot.Quantity(quantity));
    assertThatThrownBy(() ->
            new FixDeliveryRecipient(
                SimpleMatchUuids.uuidV7(),
                new SessionID("FIX.4.4", "XTAI", "T123401"),
                order))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @DisplayName("FIX report context rejects an absent client order identity")
  @Test
  void rejectsBlankClientOrderIdentity() {
    assertThatThrownBy(() -> new FixOrderSnapshot.ClientOrderId(""))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("cl_ord_id must not be blank");
  }

  @DisplayName("FIX report context rejects a missing order identity")
  @Test
  void rejectsMissingOrderIdentity() {
    assertThatThrownBy(
            () ->
                new FixOrderSnapshot(
                    null,
                    new FixOrderSnapshot.ClientOrderId("C1"),
                    new FixOrderSnapshot.Symbol("AAPL"),
                    OrderSide.BUY,
                    new FixOrderSnapshot.Quantity("10")))
        .isInstanceOf(NullPointerException.class)
        .hasMessage("orderId");
  }
}
