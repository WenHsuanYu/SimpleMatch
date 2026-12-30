package com.simplematch.marketdata.store;

import java.math.BigInteger;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** Immutable domain representation of a committed Market Data L2 book and daily stats snapshot. */
public record BookSnapshot(
    SnapshotHeader header,
    Instrument instrument,
    BookDepth depth,
    TradeActivity trades) {

  /** Validates core snapshot and pre-trade invariants. */
  public BookSnapshot {
    Objects.requireNonNull(header, "header");
    Objects.requireNonNull(instrument, "instrument");
    Objects.requireNonNull(depth, "depth");
    Objects.requireNonNull(trades, "trades");
    if (header.instrumentSequence() == 0) {
      if (!header.isPreTrade() || !depth.isEmpty() || trades.lastTrade().isPresent()) {
        throw new IllegalArgumentException(
            "Pre-trade initial Snapshot must have empty book, zero stats, and no source offset");
      }
    }
  }

  /** Creates a truthful pre-trade snapshot with empty book, zero stats, and no source offset. */
  static BookSnapshot preTrade(String tradingSessionId, Instrument instrument) {
    return new BookSnapshot(
        SnapshotHeader.preTrade(tradingSessionId),
        instrument,
        BookDepth.EMPTY,
        TradeActivity.EMPTY);
  }

  public String eventId() {
    return header.eventId();
  }

  public String sourceMatchingEventId() {
    return header.sourceMatchingEventId();
  }

  public String tradingSessionId() {
    return header.tradingSessionId();
  }

  public long instrumentSequence() {
    return header.instrumentSequence();
  }

  public int sourcePartitionId() {
    return header.sourcePosition().partitionId();
  }

  public long sourceKafkaOffset() {
    return header.sourcePosition().kafkaOffset();
  }

  public long generatedAtUnixMs() {
    return header.sourcePosition().generatedAtUnixMs();
  }

  public List<PriceLevel> bids() {
    return depth.bids().levels();
  }

  public List<PriceLevel> asks() {
    return depth.asks().levels();
  }

  public long totalBidQuantityShares() {
    return depth.bids().quantityShares();
  }

  public long totalBidOrderCount() {
    return depth.bids().orderCount();
  }

  public long totalAskQuantityShares() {
    return depth.asks().quantityShares();
  }

  public long totalAskOrderCount() {
    return depth.asks().orderCount();
  }

  public Optional<LastTrade> lastTrade() {
    return trades.lastTrade();
  }

  public DailyTradeStats dailyTradeStats() {
    return trades.dailyTradeStats();
  }

  /** Kafka source coordinates and observation timestamp for one committed snapshot. */
  public record SourcePosition(int partitionId, long kafkaOffset, long generatedAtUnixMs) {}

  /** Provenance header for one committed or pre-trade snapshot. */
  public record SnapshotHeader(
      String eventId,
      String sourceMatchingEventId,
      String tradingSessionId,
      long instrumentSequence,
      SourcePosition sourcePosition) {
    /** Validates non-null provenance fields and non-negative sequence. */
    public SnapshotHeader {
      Objects.requireNonNull(eventId, "eventId");
      Objects.requireNonNull(sourceMatchingEventId, "sourceMatchingEventId");
      Objects.requireNonNull(tradingSessionId, "tradingSessionId");
      if (instrumentSequence < 0) {
        throw new IllegalArgumentException("Snapshot sequence must not be negative");
      }
      Objects.requireNonNull(sourcePosition, "sourcePosition");
    }

    static SnapshotHeader preTrade(String tradingSessionId) {
      return new SnapshotHeader("", "", tradingSessionId, 0L, new SourcePosition(0, -1L, 0L));
    }

    boolean isPreTrade() {
      return eventId.isEmpty()
          && sourceMatchingEventId.isEmpty()
          && sourcePosition.kafkaOffset() == -1L;
    }
  }

  /** Venue-qualified instrument identity validated at construction time. */
  public record Instrument(String venueMic, String symbol) {
    /** Enforces canonical Taiwan venue MIC and symbol format. */
    public Instrument {
      if (!"XTAI".equals(venueMic) && !"ROCO".equals(venueMic)) {
        throw new IllegalArgumentException("venue_mic must be XTAI or ROCO");
      }
      if (symbol == null || !symbol.matches("[A-Z0-9]{1,12}")) {
        throw new IllegalArgumentException(
            "symbol must contain 1-12 uppercase letters or digits");
      }
    }

    /** Returns the canonical {@code venueMic:symbol} key. */
    public String qualifiedKey() {
      return venueMic + ":" + symbol;
    }
  }

  /** Aggregated price level in the top-5 book depth. */
  public record PriceLevel(long priceUnits, long quantityShares, long orderCount) {}

  /** Top-5 levels and full-depth totals for one side of the order book. */
  public record SideDepth(List<PriceLevel> levels, long quantityShares, long orderCount) {
    /** Empty side depth with zero resting shares and orders. */
    public static final SideDepth EMPTY = new SideDepth(List.of(), 0L, 0L);

    /** Defensively copies price levels. */
    public SideDepth {
      levels = List.copyOf(Objects.requireNonNull(levels, "levels"));
    }

    boolean isEmpty() {
      return levels.isEmpty() && quantityShares == 0L && orderCount == 0L;
    }
  }

  /** Bid and ask book depth for one instrument snapshot. */
  public record BookDepth(SideDepth bids, SideDepth asks) {
    /** Empty two-sided book depth. */
    public static final BookDepth EMPTY = new BookDepth(SideDepth.EMPTY, SideDepth.EMPTY);

    /** Requires non-null bid and ask depths. */
    public BookDepth {
      Objects.requireNonNull(bids, "bids");
      Objects.requireNonNull(asks, "asks");
    }

    boolean isEmpty() {
      return bids.isEmpty() && asks.isEmpty();
    }
  }

  /** Most recent executed trade price, quantity, and actual UTC execution time. */
  public record LastTrade(long priceUnits, long quantityShares, long executedAtUnixMs) {
    /** Requires positive trade price/quantity and non-negative trade execution time. */
    public LastTrade {
      if (priceUnits <= 0 || quantityShares <= 0 || executedAtUnixMs < 0) {
        throw new IllegalArgumentException("last trade facts are invalid");
      }
    }
  }

  /** Actual intraday open/high/low price range once at least one trade has executed. */
  public record PriceRange(long openPriceUnits, long highPriceUnits, long lowPriceUnits) {
    /** Enforces positive ordered open/high/low trade prices. */
    public PriceRange {
      if (openPriceUnits <= 0 || highPriceUnits <= 0 || lowPriceUnits <= 0
          || highPriceUnits < lowPriceUnits
          || openPriceUnits < lowPriceUnits || openPriceUnits > highPriceUnits) {
        throw new IllegalArgumentException("Daily OHLC price range is invalid");
      }
    }

    PriceRange include(long priceUnits) {
      return new PriceRange(
          openPriceUnits, Math.max(highPriceUnits, priceUnits), Math.min(lowPriceUnits, priceUnits));
    }
  }

  /** Cumulative intraday trade volume, exact turnover, and trade count. */
  public record DayTotals(
      long cumulativeVolumeShares, BigInteger cumulativeTurnoverUnits, long tradeCount) {
    /** Zero-trade daily totals. */
    public static final DayTotals ZERO = new DayTotals(0L, BigInteger.ZERO, 0L);

    /** Enforces non-negative cumulative trade totals and zero/positive consistency. */
    public DayTotals {
      Objects.requireNonNull(cumulativeTurnoverUnits, "cumulativeTurnoverUnits");
      if (cumulativeVolumeShares < 0 || tradeCount < 0
          || cumulativeTurnoverUnits.signum() < 0) {
        throw new IllegalArgumentException("Daily trade totals must not be negative");
      }
      if (tradeCount == 0
          && (cumulativeVolumeShares != 0 || cumulativeTurnoverUnits.signum() != 0)) {
        throw new IllegalArgumentException("Zero-trade daily totals must be zero");
      }
      if (tradeCount > 0
          && (cumulativeVolumeShares <= 0 || cumulativeTurnoverUnits.signum() <= 0)) {
        throw new IllegalArgumentException("Non-empty daily totals must be positive");
      }
    }

    DayTotals addTrade(long priceUnits, long quantityShares) {
      return new DayTotals(
          Math.addExact(cumulativeVolumeShares, quantityShares),
          cumulativeTurnoverUnits.add(
              BigInteger.valueOf(priceUnits).multiply(BigInteger.valueOf(quantityShares))),
          Math.addExact(tradeCount, 1L));
    }
  }

  /** Actual current-day trade statistics; OHLC range is absent before the first trade. */
  public record DailyTradeStats(Optional<PriceRange> priceRange, DayTotals totals) {
    /** Zero-trade daily state before any actual trade executes. */
    public static final DailyTradeStats EMPTY =
        new DailyTradeStats(Optional.empty(), DayTotals.ZERO);

    /** Enforces exact coupling between OHLC presence and positive trade count. */
    public DailyTradeStats {
      Objects.requireNonNull(priceRange, "priceRange");
      Objects.requireNonNull(totals, "totals");
      if (priceRange.isPresent() != (totals.tradeCount() > 0)) {
        throw new IllegalArgumentException(
            "Daily OHLC price range presence must match positive trade count");
      }
    }

    public Optional<Long> openPriceUnits() {
      return priceRange.map(PriceRange::openPriceUnits);
    }

    public Optional<Long> highPriceUnits() {
      return priceRange.map(PriceRange::highPriceUnits);
    }

    public Optional<Long> lowPriceUnits() {
      return priceRange.map(PriceRange::lowPriceUnits);
    }

    public long cumulativeVolumeShares() {
      return totals.cumulativeVolumeShares();
    }

    public BigInteger cumulativeTurnoverUnits() {
      return totals.cumulativeTurnoverUnits();
    }

    public long tradeCount() {
      return totals.tradeCount();
    }

    /** Returns updated daily statistics after one source-ordered trade executes. */
    DailyTradeStats recordTrade(long priceUnits, long quantityShares) {
      if (priceUnits <= 0 || quantityShares <= 0) {
        throw new IllegalArgumentException("Trade price and quantity must be positive");
      }
      final PriceRange nextRange = priceRange
          .map(range -> range.include(priceUnits))
          .orElseGet(() -> new PriceRange(priceUnits, priceUnits, priceUnits));
      return new DailyTradeStats(Optional.of(nextRange), totals.addTrade(priceUnits, quantityShares));
    }
  }

  /** Coupled latest trade and current-day cumulative trade statistics. */
  public record TradeActivity(Optional<LastTrade> lastTrade, DailyTradeStats dailyTradeStats) {
    /** Pre-trade state with no executed trades. */
    public static final TradeActivity EMPTY =
        new TradeActivity(Optional.empty(), DailyTradeStats.EMPTY);

    /** Enforces coupling between last-trade presence and positive daily trade count. */
    public TradeActivity {
      Objects.requireNonNull(lastTrade, "lastTrade");
      Objects.requireNonNull(dailyTradeStats, "dailyTradeStats");
      if (lastTrade.isPresent() != (dailyTradeStats.tradeCount() > 0)) {
        throw new IllegalArgumentException(
            "LastTrade presence must match positive daily trade count");
      }
    }

    TradeActivity recordTrade(long priceUnits, long quantityShares, long executedAtUnixMs) {
      return new TradeActivity(
          Optional.of(new LastTrade(priceUnits, quantityShares, executedAtUnixMs)),
          dailyTradeStats.recordTrade(priceUnits, quantityShares));
    }
  }
}
