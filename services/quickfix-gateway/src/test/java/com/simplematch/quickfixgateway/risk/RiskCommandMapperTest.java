package com.simplematch.quickfixgateway.risk;

import static org.assertj.core.api.Assertions.assertThat;

import com.simplematch.config.SimpleMatchUuids;
import com.simplematch.contracts.v2.VenueMic;
import com.simplematch.proto.v1.Side;
import com.simplematch.proto.v1.risk.CancelOrderCommand;
import com.simplematch.proto.v1.risk.NewOrderCommand;
import com.simplematch.quickfixgateway.domain.OrderSide;
import com.simplematch.quickfixgateway.domain.OrderType;
import com.simplematch.quickfixgateway.domain.TimeInForce;
import com.simplematch.quickfixgateway.wal.FixSessionIdentity;
import com.simplematch.quickfixgateway.wal.WalCommand;
import com.simplematch.quickfixgateway.wal.WalMetadata;
import com.simplematch.quickfixgateway.wal.WalOrderReference;
import com.simplematch.quickfixgateway.wal.WalOrderTerms;
import com.simplematch.quickfixgateway.wal.WalRecord;
import java.time.Instant;
import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import quickfix.SessionID;

class RiskCommandMapperTest {
  private static final Instant CREATED_AT = Instant.parse("2024-03-27T08:09:10.123Z");
  private static final LocalDate TRADING_DAY = LocalDate.of(2024, 3, 27);
  private static final String ACCOUNT_ID = "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c13";

  private final RiskCommandMapper mapper =
      new RiskCommandMapper(VenueMic.parse("XTAI"), TRADING_DAY);

  @Test
  void newAndCancelShareStableInternalOrderIdentity() {
    final WalRecord newOrder = newOrder(CREATED_AT);
    final WalRecord cancel = cancel(CREATED_AT);

    final NewOrderCommand mappedNewOrder = mapper.toNewOrder(newOrder);
    final CancelOrderCommand mappedCancel =
        mapper.toCancelOrder(cancel, mappedNewOrder.getOrderId());

    assertThat(mappedNewOrder.getOrderId()).isEqualTo(newOrder.recordId());
    assertThat(mappedCancel.getOrderId()).isEqualTo(mappedNewOrder.getOrderId());
    assertThat(UUID.fromString(mappedNewOrder.getOrderId())).isNotNull();
    assertThat(newOrder.orderId()).isEqualTo("O-C1");
    assertThat(cancel.orderId()).isEqualTo("O-C1");
    assertThat(mappedNewOrder.getCommandId()).isEqualTo(newOrder.recordId());
    assertThat(mappedCancel.getCommandId()).isEqualTo(cancel.recordId());
  }

  @Test
  void configuredSessionDayRemainsAuthoritativeAfterTheWallClockAdvances() {
    final WalRecord first = newOrder(CREATED_AT.plus(1, ChronoUnit.DAYS));
    final NewOrderCommand newOrder = mapper.toNewOrder(first);
    final CancelOrderCommand cancel =
        mapper.toCancelOrder(cancel(CREATED_AT.plus(1, ChronoUnit.DAYS)), newOrder.getOrderId());

    assertThat(newOrder.getTradingDay()).isEqualTo(TRADING_DAY.toString());
    assertThat(cancel.getTradingDay()).isEqualTo(TRADING_DAY.toString());
    assertThat(newOrder.getOrderId()).isEqualTo(first.recordId());
    assertThat(cancel.getOrderId()).isEqualTo(newOrder.getOrderId());
  }

  @Test
  void mapsWalTermsDirectlyToTypedV2Values() {
    final NewOrderCommand mapped = mapper.toNewOrder(newOrder(CREATED_AT));

    assertThat(mapped.getAccountId()).isEqualTo(ACCOUNT_ID);
    assertThat(mapped.getInstrument().getSymbol()).isEqualTo("2330");
    assertThat(mapped.getInstrument().getVenueMic()).isEqualTo("XTAI");
    assertThat(mapped.getSide()).isEqualTo(Side.SIDE_BUY);
    assertThat(mapped.getQuantityShares()).isEqualTo(10L);
    assertThat(mapped.getLimitPriceUnits()).isEqualTo(1_000_000L);
    assertThat(mapped.getEstimatedNotionalUnits()).isEqualTo(10_000_000L);
    assertThat(mapped.getOrderType()).isEqualTo(com.simplematch.proto.v1.OrderType.ORDER_TYPE_LIMIT);
    assertThat(mapped.getTif()).isEqualTo(com.simplematch.proto.v1.TimeInForce.TIME_IN_FORCE_ROD);
  }

  private WalRecord newOrder(Instant createdAt) {
    return new WalRecord(
        metadata(createdAt),
        session(),
        new WalOrderReference("O-C1", "C1", "", ACCOUNT_ID, "1234"),
        new WalCommand.NewOrder(
            new WalOrderTerms(
                "2330",
                OrderSide.BUY,
                "10",
                "100",
                OrderType.LIMIT,
                TimeInForce.ROD)));
  }

  private WalRecord cancel(Instant createdAt) {
    return new WalRecord(
        metadata(createdAt),
        session(),
        new WalOrderReference("O-C1", "CXL-1", "C1", ACCOUNT_ID, "1234"),
        new WalCommand.Cancel("2330", OrderSide.BUY));
  }

  private WalMetadata metadata(Instant createdAt) {
    return new WalMetadata(
        SimpleMatchUuids.uuidV7().toString(),
        createdAt.toEpochMilli(),
        "quickfix-gateway");
  }

  private FixSessionIdentity session() {
    final SessionID sessionId = new SessionID("FIX.4.4", "XTAI", "T123402");
    return new FixSessionIdentity("T123402", "XTAI", sessionId.toString());
  }
}
