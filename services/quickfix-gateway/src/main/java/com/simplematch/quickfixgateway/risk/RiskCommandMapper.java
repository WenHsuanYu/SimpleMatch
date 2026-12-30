package com.simplematch.quickfixgateway.risk;

import com.simplematch.contracts.v2.DomainValidationException;
import com.simplematch.contracts.v2.ShareQuantity;
import com.simplematch.contracts.v2.TwdPrice;
import com.simplematch.contracts.v2.V2ContractValidator;
import com.simplematch.contracts.v2.VenueMic;
import com.simplematch.proto.v1.Currency;
import com.simplematch.proto.v1.EventMetadata;
import com.simplematch.proto.v1.SessionState;
import com.simplematch.proto.v1.Side;
import com.simplematch.proto.v1.VenueInstrument;
import com.simplematch.proto.v1.risk.CancelOrderCommand;
import com.simplematch.proto.v1.risk.NewOrderCommand;
import com.simplematch.quickfixgateway.domain.OrderSide;
import com.simplematch.quickfixgateway.domain.OrderType;
import com.simplematch.quickfixgateway.domain.TimeInForce;
import com.simplematch.quickfixgateway.wal.WalCommand;
import com.simplematch.quickfixgateway.wal.WalOrderTerms;
import com.simplematch.quickfixgateway.wal.WalRecord;
import java.time.LocalDate;
import java.util.Objects;

/** Maps durable Gateway commands directly to the production v2 Risk admission contract. */
final class RiskCommandMapper {
  private final VenueMic ingressVenue;
  private final LocalDate tradingDay;
  private final V2ContractValidator validator;

  /** Creates a direct WAL-to-v2 mapper for the configured ingress session. */
  RiskCommandMapper(VenueMic ingressVenue, LocalDate tradingDay) {
    this(ingressVenue, tradingDay, new V2ContractValidator());
  }

  RiskCommandMapper(
      VenueMic ingressVenue,
      LocalDate tradingDay,
      V2ContractValidator validator) {
    this.ingressVenue = Objects.requireNonNull(ingressVenue, "ingressVenue");
    this.tradingDay = Objects.requireNonNull(tradingDay, "tradingDay");
    this.validator = Objects.requireNonNull(validator, "validator");
  }

  /** Maps a durable new-order record directly to a validated v2 Risk command. */
  NewOrderCommand toNewOrder(WalRecord record) {
    if (!(record.command() instanceof WalCommand.NewOrder newOrder)) {
      throw new DomainValidationException("WAL command must be a new order");
    }
    requirePositiveTimestamp(record);
    final WalOrderTerms terms = newOrder.terms();
    final ShareQuantity quantity = ShareQuantity.parse(terms.quantity());
    final NewOrderCommand.Builder builder =
        NewOrderCommand.newBuilder()
            .setMetadata(metadata(record))
            .setCommandId(record.recordId())
            .setOrderId(record.recordId())
            .setAccountId(record.accountId())
            .setInstrument(instrument(record.symbol()))
            .setSide(toProtoSide(terms.side()))
            .setQuantityShares(quantity.shares())
            .setOrderType(toProtoOrderType(terms.orderType()))
            .setTif(toProtoTimeInForce(terms.tif()))
            .setCurrency(Currency.CURRENCY_TWD)
            .setTradingDay(tradingDay.toString())
            .setSessionState(SessionState.SESSION_STATE_CONTINUOUS)
            .setSenderCompId(record.senderCompId())
            .setTargetCompId(record.targetCompId())
            .setClOrdId(record.clOrdId());
    if (terms.orderType() == OrderType.LIMIT) {
      final TwdPrice price = TwdPrice.ofDecimal(record.price());
      builder.setLimitPriceUnits(price.units());
      builder.setEstimatedNotionalUnits(estimatedNotional(price, quantity));
    }
    final NewOrderCommand mapped = builder.build();
    validator.validate(mapped);
    return mapped;
  }

  /** Maps a durable cancellation record directly to a validated v2 Risk command. */
  CancelOrderCommand toCancelOrder(WalRecord record, String targetOrderId) {
    if (!(record.command() instanceof WalCommand.Cancel cancel)) {
      throw new DomainValidationException("WAL command must be a cancellation");
    }
    if (!cancel.hasOrderContext()) {
      throw new DomainValidationException(
          "Cancel WAL must include symbol and side for v2 Risk admission");
    }
    requirePositiveTimestamp(record);
    final CancelOrderCommand mapped =
        CancelOrderCommand.newBuilder()
            .setMetadata(metadata(record))
            .setCommandId(record.recordId())
            .setOrderId(Objects.requireNonNull(targetOrderId, "targetOrderId"))
            .setAccountId(record.accountId())
            .setInstrument(instrument(record.symbol()))
            .setTradingDay(tradingDay.toString())
            .setSessionState(SessionState.SESSION_STATE_CONTINUOUS)
            .setSenderCompId(record.senderCompId())
            .setTargetCompId(record.targetCompId())
            .setClOrdId(record.clOrdId())
            .setOrigClOrdId(record.origClOrdId())
            .setSide(toProtoSide(cancel.side().orElseThrow()))
            .build();
    validator.validate(mapped);
    return mapped;
  }

  private static void requirePositiveTimestamp(WalRecord record) {
    if (record.createdAtUnixMs() <= 0) {
      throw new IllegalArgumentException("created_at_unix_ms must be positive");
    }
  }

  private EventMetadata metadata(WalRecord record) {
    return EventMetadata.newBuilder()
        .setEventId(record.recordId())
        .setCreatedAtUnixMs(record.createdAtUnixMs())
        .setSourceService(record.sourceService())
        .setCorrelationId(record.recordId())
        .build();
  }

  private VenueInstrument instrument(String symbol) {
    return VenueInstrument.newBuilder().setSymbol(symbol).setVenueMic(ingressVenue.name()).build();
  }

  private static Side toProtoSide(OrderSide side) {
    return switch (side) {
      case BUY -> Side.SIDE_BUY;
      case SELL -> Side.SIDE_SELL;
    };
  }

  private static com.simplematch.proto.v1.OrderType toProtoOrderType(OrderType orderType) {
    return switch (orderType) {
      case LIMIT -> com.simplematch.proto.v1.OrderType.ORDER_TYPE_LIMIT;
      case MARKET -> com.simplematch.proto.v1.OrderType.ORDER_TYPE_MARKET;
    };
  }

  private static com.simplematch.proto.v1.TimeInForce toProtoTimeInForce(TimeInForce tif) {
    return switch (tif) {
      case ROD -> com.simplematch.proto.v1.TimeInForce.TIME_IN_FORCE_ROD;
      case IOC -> com.simplematch.proto.v1.TimeInForce.TIME_IN_FORCE_IOC;
      case FOK -> com.simplematch.proto.v1.TimeInForce.TIME_IN_FORCE_FOK;
    };
  }

  private long estimatedNotional(TwdPrice price, ShareQuantity quantity) {
    try {
      return Math.multiplyExact(price.units(), quantity.shares());
    } catch (ArithmeticException exception) {
      throw new DomainValidationException("estimated_notional exceeds signed 64-bit range");
    }
  }
}
