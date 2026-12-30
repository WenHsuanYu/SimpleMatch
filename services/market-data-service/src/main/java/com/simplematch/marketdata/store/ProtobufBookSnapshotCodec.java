package com.simplematch.marketdata.store;

import com.google.protobuf.InvalidProtocolBufferException;
import com.simplematch.marketdata.store.BookSnapshot.BookDepth;
import com.simplematch.marketdata.store.BookSnapshot.DailyTradeStats;
import com.simplematch.marketdata.store.BookSnapshot.DayTotals;
import com.simplematch.marketdata.store.BookSnapshot.Instrument;
import com.simplematch.marketdata.store.BookSnapshot.LastTrade;
import com.simplematch.marketdata.store.BookSnapshot.PriceRange;
import com.simplematch.marketdata.store.BookSnapshot.SideDepth;
import com.simplematch.marketdata.store.BookSnapshot.SnapshotHeader;
import com.simplematch.marketdata.store.BookSnapshot.SourcePosition;
import com.simplematch.marketdata.store.BookSnapshot.TradeActivity;
import com.simplematch.proto.v1.VenueInstrument;
import com.simplematch.proto.v1.marketdata.MarketDataSnapshot;
import com.simplematch.proto.v1.marketdata.PriceLevel;
import java.math.BigInteger;
import java.util.List;
import java.util.Optional;

/** Encapsulates Protobuf wire and storage serialization for {@link BookSnapshot}. */
final class ProtobufBookSnapshotCodec {
  private ProtobufBookSnapshotCodec() {}

  static MarketDataSnapshot toProto(BookSnapshot snapshot) {
    return toProto(snapshot, null);
  }

  static MarketDataSnapshot toProto(BookSnapshot snapshot, PublicReferenceCatalog catalog) {
    final DailyTradeStats stats = snapshot.dailyTradeStats();
    final var builder = MarketDataSnapshot.newBuilder()
        .setEventId(snapshot.eventId())
        .setSourceMatchingEventId(snapshot.sourceMatchingEventId())
        .setTradingSessionId(snapshot.tradingSessionId())
        .setInstrument(VenueInstrument.newBuilder()
            .setVenueMic(snapshot.instrument().venueMic())
            .setSymbol(snapshot.instrument().symbol())
            .build())
        .setInstrumentSequence(snapshot.instrumentSequence())
        .setSourcePartitionId(snapshot.sourcePartitionId())
        .setSourceKafkaOffset(snapshot.sourceKafkaOffset())
        .setGeneratedAtUnixMs(snapshot.generatedAtUnixMs())
        .setIsSnapshot(true)
        .setTotalBidQuantityShares(snapshot.totalBidQuantityShares())
        .setTotalBidOrderCount(snapshot.totalBidOrderCount())
        .setTotalAskQuantityShares(snapshot.totalAskQuantityShares())
        .setTotalAskOrderCount(snapshot.totalAskOrderCount())
        .setCumulativeVolumeShares(stats.cumulativeVolumeShares())
        .setCumulativeTurnoverUnits(stats.cumulativeTurnoverUnits().toString())
        .setTradeCount(stats.tradeCount());
    stats.priceRange().ifPresent(range -> builder
        .setOpenPriceUnits(range.openPriceUnits())
        .setHighPriceUnits(range.highPriceUnits())
        .setLowPriceUnits(range.lowPriceUnits()));
    for (var bid : snapshot.bids()) {
      builder.addBids(PriceLevel.newBuilder()
          .setPriceUnits(bid.priceUnits())
          .setQuantityShares(bid.quantityShares())
          .setOrderCount(bid.orderCount())
          .build());
    }
    for (var ask : snapshot.asks()) {
      builder.addAsks(PriceLevel.newBuilder()
          .setPriceUnits(ask.priceUnits())
          .setQuantityShares(ask.quantityShares())
          .setOrderCount(ask.orderCount())
          .build());
    }
    snapshot.lastTrade().ifPresent(trade -> builder
        .setHasLastTrade(true)
        .setLastTradePriceUnits(trade.priceUnits())
        .setLastTradeQuantityShares(trade.quantityShares())
        .setLastTradeExecutedAtUnixMs(trade.executedAtUnixMs()));
    if (catalog != null) {
      final var pricing = catalog.derivePricing(snapshot);
      pricing.priceBand().ifPresent(band -> builder
          .setReferencePriceUnits(band.referencePriceUnits())
          .setLowerPriceLimitUnits(band.lowerPriceLimitUnits())
          .setUpperPriceLimitUnits(band.upperPriceLimitUnits()));
      pricing.previousClosePriceUnits().ifPresent(builder::setPreviousClosePriceUnits);
      pricing.displayPriceUnits().ifPresent(builder::setDisplayPriceUnits);
      pricing.change().ifPresent(change -> builder
          .setChangePriceUnits(change.priceUnits())
          .setChangePercent(change.percent()));
    } else if (snapshot.lastTrade().isPresent()) {
      builder.setDisplayPriceUnits(snapshot.lastTrade().get().priceUnits());
    }
    return builder.build();
  }

  static byte[] toBytes(BookSnapshot snapshot) {
    return toProto(snapshot).toByteArray();
  }

  static BookSnapshot parseBytes(byte[] payload) throws InvalidProtocolBufferException {
    final MarketDataSnapshot proto = MarketDataSnapshot.parseFrom(payload);
    if (!proto.getIsSnapshot()
        || !proto.hasTotalBidQuantityShares()
        || !proto.hasTotalBidOrderCount()
        || !proto.hasTotalAskQuantityShares()
        || !proto.hasTotalAskOrderCount()) {
      throw new IllegalStateException("Committed Snapshot generation or identity is inconsistent");
    }
    final List<BookSnapshot.PriceLevel> bids = proto.getBidsList().stream()
        .map(level -> new BookSnapshot.PriceLevel(
            level.getPriceUnits(), level.getQuantityShares(), level.getOrderCount()))
        .toList();
    final List<BookSnapshot.PriceLevel> asks = proto.getAsksList().stream()
        .map(level -> new BookSnapshot.PriceLevel(
            level.getPriceUnits(), level.getQuantityShares(), level.getOrderCount()))
        .toList();
    if (proto.getHasLastTrade() && !proto.hasLastTradeExecutedAtUnixMs()) {
      throw new IllegalStateException("Committed Snapshot last trade is missing executedAtUnixMs");
    }
    final Optional<LastTrade> lastTrade = proto.getHasLastTrade()
        ? Optional.of(new LastTrade(
            proto.getLastTradePriceUnits(),
            proto.getLastTradeQuantityShares(),
            proto.getLastTradeExecutedAtUnixMs()))
        : Optional.empty();
    final var header = new SnapshotHeader(
        proto.getEventId(),
        proto.getSourceMatchingEventId(),
        proto.getTradingSessionId(),
        proto.getInstrumentSequence(),
        new SourcePosition(
            proto.getSourcePartitionId(), proto.getSourceKafkaOffset(),
            proto.getGeneratedAtUnixMs()));
    final var depth = new BookDepth(
        new SideDepth(bids, proto.getTotalBidQuantityShares(), proto.getTotalBidOrderCount()),
        new SideDepth(asks, proto.getTotalAskQuantityShares(), proto.getTotalAskOrderCount()));
    final var trades = new TradeActivity(lastTrade, parseDailyTradeStats(proto));
    return new BookSnapshot(
        header,
        new Instrument(proto.getInstrument().getVenueMic(), proto.getInstrument().getSymbol()),
        depth,
        trades);
  }

  private static DailyTradeStats parseDailyTradeStats(MarketDataSnapshot proto) {
    final String turnoverText = proto.getCumulativeTurnoverUnits();
    final BigInteger turnover;
    try {
      turnover = turnoverText.isEmpty() ? BigInteger.ZERO : new BigInteger(turnoverText);
    } catch (NumberFormatException invalid) {
      throw new IllegalStateException(
          "Committed Snapshot cumulative_turnover_units is invalid", invalid);
    }
    final boolean hasAnyPrice = proto.hasOpenPriceUnits()
        || proto.hasHighPriceUnits() || proto.hasLowPriceUnits();
    final boolean hasAllPrices = proto.hasOpenPriceUnits()
        && proto.hasHighPriceUnits() && proto.hasLowPriceUnits();
    if (hasAnyPrice && !hasAllPrices) {
      throw new IllegalStateException(
          "Committed Snapshot daily trade statistics have partial OHLC prices");
    }
    try {
      final Optional<PriceRange> range = hasAllPrices
          ? Optional.of(new PriceRange(
              proto.getOpenPriceUnits(), proto.getHighPriceUnits(), proto.getLowPriceUnits()))
          : Optional.empty();
      final var totals = new DayTotals(
          proto.getCumulativeVolumeShares(), turnover, proto.getTradeCount());
      return new DailyTradeStats(range, totals);
    } catch (IllegalArgumentException invalid) {
      throw new IllegalStateException(
          "Committed Snapshot daily trade statistics are inconsistent", invalid);
    }
  }
}
