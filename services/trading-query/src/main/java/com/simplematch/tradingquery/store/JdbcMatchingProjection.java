package com.simplematch.tradingquery.store;

import com.google.protobuf.ByteString;
import com.simplematch.proto.v1.matching.MatchingEvent;
import com.simplematch.proto.v1.matching.OrderTerminal;
import com.simplematch.proto.v1.matching.TradeLeg;
import java.time.LocalDate;
import java.util.UUID;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcOperations;

/** Writes final Matching Event order and execution projections. */
final class JdbcMatchingProjection {
  private static final String ORDER_INSERT_COLUMNS =
      "(order_id, account_id, venue_mic, symbol, side, state, "
          + "leaves_quantity_shares, last_event_id, source_partition_id, "
          + "source_offset_value, updated_at_unix_ms, trading_day)";
  private static final String ORDER_VALUES = "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
  private static final String EXECUTION_INSERT_COLUMNS =
      "(trade_id, order_id, account_id, venue_mic, symbol, side, "
          + "fill_quantity_shares, fill_price_units, cumulative_quantity_shares, "
          + "leaves_quantity_shares, average_price_units, source_event_id, "
          + "source_partition_id, source_offset_value, executed_at_unix_ms, trading_day)";
  private static final String EXECUTION_VALUES =
      "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

  private JdbcMatchingProjection() {}

  static void project(
      JdbcOperations jdbcTemplate,
      MatchingEvent event,
      String eventId,
      ProjectionPosition position) {
    final var source = new ProjectionSource(eventId, position,
        LocalDate.parse(event.getArtifactIdentity().getTradingDay()));
    switch (event.getEventType()) {
      case MATCHING_EVENT_TYPE_ORDER_RESTED -> {
        final var rested = event.getOrderRested();
        upsertOrder(
            jdbcTemplate,
            new OrderProjection(
                new OrderIdentity(
                    rested.getOrderId(),
                    rested.getAccountId(),
                    new InstrumentProjection(
                        rested.getInstrument().getVenueMic(), rested.getInstrument().getSymbol()),
                    rested.getSide().name()),
                new OrderState("RESTING", rested.getLeavesQuantityShares()),
                source));
      }
      case MATCHING_EVENT_TYPE_TRADE_EXECUTED ->
          projectTrade(jdbcTemplate, event, source);
      case MATCHING_EVENT_TYPE_ORDER_CANCELLED ->
          projectTerminal(jdbcTemplate, event.getOrderCancelled(), "CANCELED", source);
      case MATCHING_EVENT_TYPE_ORDER_EXPIRED ->
          projectTerminal(jdbcTemplate, event.getOrderExpired(), "EXPIRED", source);
      default -> throw new IllegalArgumentException(
          "Matching Event type must be a validated final event type");
    }
  }

  private static void projectTrade(
      JdbcOperations jdbcTemplate,
      MatchingEvent event,
      ProjectionSource source) {
    final var trade = event.getTradeExecuted();
    final var context = new TradeContext(
        event.getEventId(),
        new InstrumentProjection(
            trade.getInstrument().getVenueMic(), trade.getInstrument().getSymbol()),
        new TradeFill(
            trade.getQuantityShares(), trade.getPriceUnits(), trade.getExecutedAtUnixMs()),
        source);
    projectTradeLeg(jdbcTemplate, trade.getMaker(), context);
    projectTradeLeg(jdbcTemplate, trade.getTaker(), context);
  }

  private static void projectTradeLeg(
      JdbcOperations jdbcTemplate, TradeLeg leg, TradeContext context) {
    upsertOrder(
        jdbcTemplate,
        new OrderProjection(
            new OrderIdentity(
                leg.getOrderId(), leg.getAccountId(), context.instrument(), leg.getSide().name()),
            new OrderState(orderState(leg), leg.getLeavesQuantityShares()),
            context.source()));
    insertExecution(jdbcTemplate, leg, context);
  }

  private static String orderState(TradeLeg leg) {
    return switch (leg.getResultingState()) {
      case TRADE_LEG_STATE_FILLED -> "FILLED";
      case TRADE_LEG_STATE_PARTIALLY_FILLED -> "PARTIALLY_FILLED";
      case TRADE_LEG_STATE_UNSPECIFIED, UNRECOGNIZED ->
          throw new IllegalArgumentException("Matching trade leg state must be validated");
    };
  }

  private static void projectTerminal(
      JdbcOperations jdbcTemplate, OrderTerminal terminal, String state, ProjectionSource source) {
    upsertOrder(
        jdbcTemplate,
        new OrderProjection(
            new OrderIdentity(
                terminal.getOrderId(),
                terminal.getAccountId(),
                new InstrumentProjection(
                    terminal.getInstrument().getVenueMic(), terminal.getInstrument().getSymbol()),
                terminal.getSide().name()),
            new OrderState(state, terminal.getLeavesQuantityShares()),
            source));
  }

  private static void upsertOrder(JdbcOperations jdbcTemplate, OrderProjection projection) {
    final OrderIdentity identity = projection.identity();
    final Object[] values = {
      UUID.fromString(identity.orderId()),
      UUID.fromString(identity.accountId()),
      identity.instrument().venueMic(),
      identity.instrument().symbol(),
      identity.side(),
      projection.orderState().state(),
      projection.orderState().leavesQuantity(),
      projection.source().eventId(),
      projection.source().position().partition(),
      projection.source().position().offset(),
      projection.source().position().observedAtUnixMs(),
      projection.source().tradingDay()
    };
    final int changed = jdbcTemplate.update(
        "INSERT INTO query_service.order_read_model "
            + ORDER_INSERT_COLUMNS
            + " "
            + ORDER_VALUES
            + " ON CONFLICT (order_id) DO UPDATE SET "
            + "state = EXCLUDED.state, "
            + "leaves_quantity_shares = EXCLUDED.leaves_quantity_shares, "
            + "last_event_id = EXCLUDED.last_event_id, "
            + "source_partition_id = EXCLUDED.source_partition_id, "
            + "source_offset_value = EXCLUDED.source_offset_value, "
            + "updated_at_unix_ms = EXCLUDED.updated_at_unix_ms, "
            + "trading_day = EXCLUDED.trading_day "
            + "WHERE (order_read_model.trading_day IS NULL "
            + "OR order_read_model.trading_day = EXCLUDED.trading_day) "
            + "AND order_read_model.account_id = EXCLUDED.account_id "
            + "AND order_read_model.venue_mic = EXCLUDED.venue_mic "
            + "AND order_read_model.symbol = EXCLUDED.symbol "
            + "AND order_read_model.side = EXCLUDED.side",
        values);
    if (changed != 1) {
      throw new DataIntegrityViolationException(
          "Query order identity conflicts with durable state");
    }
  }

  private static void insertExecution(
      JdbcOperations jdbcTemplate, TradeLeg leg, TradeContext context) {
    final Object[] values = {
      context.tradeId().toByteArray(),
      UUID.fromString(leg.getOrderId()),
      UUID.fromString(leg.getAccountId()),
      context.instrument().venueMic(),
      context.instrument().symbol(),
      leg.getSide().name(),
      context.fill().quantityShares(),
      context.fill().priceUnits(),
      leg.getCumulativeQuantityShares(),
      leg.getLeavesQuantityShares(),
      leg.getAveragePriceUnits(),
      context.source().eventId(),
      context.source().position().partition(),
      context.source().position().offset(),
      context.fill().executedAtUnixMs(),
      context.source().tradingDay()
    };
    jdbcTemplate.update(
        "INSERT INTO query_service.execution_read_model "
            + EXECUTION_INSERT_COLUMNS
            + " "
            + EXECUTION_VALUES,
        values);
  }

  private record InstrumentProjection(String venueMic, String symbol) {}

  private record OrderIdentity(
      String orderId, String accountId, InstrumentProjection instrument, String side) {}

  private record OrderState(String state, long leavesQuantity) {}

  private record ProjectionSource(
      String eventId, ProjectionPosition position, LocalDate tradingDay) {}

  private record OrderProjection(
      OrderIdentity identity, OrderState orderState, ProjectionSource source) {}

  private record TradeFill(long quantityShares, long priceUnits, long executedAtUnixMs) {}

  private record TradeContext(
      ByteString tradeId,
      InstrumentProjection instrument,
      TradeFill fill,
      ProjectionSource source) {}
}
