package com.simplematch.marketdata.store;

import com.google.protobuf.InvalidProtocolBufferException;
import com.simplematch.marketdata.store.BookSnapshot.BookDepth;
import com.simplematch.marketdata.store.BookSnapshot.Instrument;
import com.simplematch.marketdata.store.BookSnapshot.PriceLevel;
import com.simplematch.marketdata.store.BookSnapshot.SideDepth;
import com.simplematch.marketdata.store.JdbcSourceLedger.SourceRecord;
import com.simplematch.proto.v1.Side;
import com.simplematch.proto.v1.matching.OrderRested;
import com.simplematch.proto.v1.matching.OrderTerminal;
import com.simplematch.proto.v1.matching.TradeExecuted;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;

/**
 * Single-threaded warm-path in-memory order book and latest-snapshot cache hydrated once from
 * PostgreSQL per generation.
 *
 * <p>Eliminates per-event PostgreSQL {@code GROUP BY + OVER ()} aggregation while preserving exact
 * crash recovery and rollback safety: any exception or offset regression invalidates the cache and
 * re-hydrates from durable PostgreSQL state.
 */
final class InMemoryOrderBook {
  private static final int TOP_DEPTH_LIMIT = 5;

  private UUID hydratedGenerationId;
  private final Map<Instrument, InstrumentBook> books = new HashMap<>();
  private final Map<Instrument, BookSnapshot> latestSnapshots = new HashMap<>();
  private final Map<Integer, Long> lastAppliedOffsets = new HashMap<>();

  /** Ensures the in-memory state matches durable PostgreSQL for this generation and offset. */
  void ensureHydrated(Connection transaction, SourceRecord source) throws SQLException {
    final UUID generationId = source.generation().id();
    final long previousOffset = lastAppliedOffsets.getOrDefault(source.partition(), -1L);
    if (generationId.equals(hydratedGenerationId) && source.offset() > previousOffset) {
      return;
    }
    invalidate();
    hydrateRestingOrders(transaction, generationId);
    hydrateLatestSnapshots(transaction, source);
    hydratedGenerationId = generationId;
  }

  /** Discards cached warm-path state so the next event re-hydrates from durable PostgreSQL. */
  void invalidate() {
    hydratedGenerationId = null;
    books.clear();
    latestSnapshots.clear();
    lastAppliedOffsets.clear();
  }

  BookSnapshot latestSnapshot(Instrument instrument) {
    return latestSnapshots.get(instrument);
  }

  void insertRestingOrder(Instrument instrument, OrderRested rested) {
    bookFor(instrument).insert(
        UUID.fromString(rested.getOrderId()),
        rested.getSide(),
        rested.getRestingPriceUnits(),
        rested.getLeavesQuantityShares());
  }

  void applyTrade(Instrument instrument, TradeExecuted trade) {
    final var maker = trade.getMaker();
    bookFor(instrument).applyMakerFill(
        UUID.fromString(maker.getOrderId()),
        trade.getQuantityShares(),
        maker.getLeavesQuantityShares());
  }

  void removeTerminalOrder(Instrument instrument, OrderTerminal terminal) {
    bookFor(instrument).remove(
        UUID.fromString(terminal.getOrderId()),
        terminal.getLeavesQuantityShares());
  }

  BookDepth depth(Instrument instrument) {
    final InstrumentBook book = books.get(instrument);
    return book == null ? BookDepth.EMPTY : new BookDepth(book.bidsDepth(), book.asksDepth());
  }

  void recordApplied(SourceRecord source, BookSnapshot snapshot) {
    latestSnapshots.put(snapshot.instrument(), snapshot);
    lastAppliedOffsets.put(source.partition(), source.offset());
  }

  void recordNonVisibleApplied(SourceRecord source) {
    lastAppliedOffsets.put(source.partition(), source.offset());
  }

  private InstrumentBook bookFor(Instrument instrument) {
    return books.computeIfAbsent(instrument, ignored -> new InstrumentBook());
  }

  private void hydrateRestingOrders(Connection transaction, UUID generationId) {
    final var jdbc = new JdbcTemplate(new SingleConnectionDataSource(transaction, true));
    jdbc.setFetchSize(512);
    JdbcClient.create(jdbc)
        .sql(
            """
            SELECT order_id, venue_mic, symbol, side, price_units, leaves_quantity_shares
            FROM market_data.market_data_order_book_entries
            WHERE generation_id = ?
            """)
        .param(generationId)
        .query(rows -> {
          final var orderId = rows.getObject(1, UUID.class);
          final var instrument = new Instrument(rows.getString(2), rows.getString(3));
          final Side side = parseSide(rows.getString(4));
          bookFor(instrument).insert(orderId, side, rows.getLong(5), rows.getLong(6));
        });
  }

  private void hydrateLatestSnapshots(Connection transaction, SourceRecord source) {
    final UUID generationId = source.generation().id();
    final var jdbc = new JdbcTemplate(new SingleConnectionDataSource(transaction, true));
    jdbc.setFetchSize(256);
    JdbcClient.create(jdbc)
        .sql(
            """
            SELECT venue_mic, symbol, instrument_sequence, snapshot_payload, generation_id
            FROM market_data.market_data_instrument_latest
            """)
        .query(rows -> {
          if (!generationId.equals(rows.getObject(5, UUID.class))) {
            throw new IllegalStateException("Latest Snapshot belongs to a stale generation");
          }
          final String venue = rows.getString(1);
          final String symbol = rows.getString(2);
          final long sequence = rows.getLong(3);
          final BookSnapshot snapshot;
          try {
            snapshot = ProtobufBookSnapshotCodec.parseBytes(rows.getBytes(4));
          } catch (InvalidProtocolBufferException invalid) {
            throw new IllegalStateException("The durable latest Snapshot is invalid", invalid);
          }
          if (sequence != snapshot.instrumentSequence()
              || !venue.equals(snapshot.instrument().venueMic())
              || !symbol.equals(snapshot.instrument().symbol())
              || !source.generation().tradingSessionId().equals(snapshot.tradingSessionId())) {
            throw new IllegalStateException(
                "Latest Snapshot identity or sequence is inconsistent");
          }
          latestSnapshots.put(snapshot.instrument(), snapshot);
        });
  }

  private static Side parseSide(String code) {
    return switch (code) {
      case "B" -> Side.SIDE_BUY;
      case "S" -> Side.SIDE_SELL;
      default -> throw new IllegalStateException("Invalid durable order-book side: " + code);
    };
  }

  private record RestingOrder(Side side, long priceUnits, long leavesQuantityShares) {}

  private static final class LevelAggregate {
    private long quantityShares;
    private long orderCount;
  }

  private static final class InstrumentBook {
    private final TreeMap<Long, LevelAggregate> bids = new TreeMap<>(Comparator.reverseOrder());
    private final TreeMap<Long, LevelAggregate> asks = new TreeMap<>();
    private final Map<UUID, RestingOrder> orders = new HashMap<>();
    private long totalBidQuantityShares;
    private long totalBidOrderCount;
    private long totalAskQuantityShares;
    private long totalAskOrderCount;

    void insert(UUID orderId, Side side, long priceUnits, long leavesQuantityShares) {
      if (orders.containsKey(orderId)) {
        throw new IllegalStateException("Duplicate resting order in in-memory order book");
      }
      final TreeMap<Long, LevelAggregate> ladder = side == Side.SIDE_BUY ? bids : asks;
      final LevelAggregate existing = ladder.get(priceUnits);
      final long nextLevelQty = Math.addExact(
          existing == null ? 0L : existing.quantityShares, leavesQuantityShares);
      final long nextLevelOrders = Math.addExact(
          existing == null ? 0L : existing.orderCount, 1L);
      if (side == Side.SIDE_BUY) {
        final long nextTotalQty = Math.addExact(totalBidQuantityShares, leavesQuantityShares);
        final long nextTotalOrders = Math.addExact(totalBidOrderCount, 1L);
        totalBidQuantityShares = nextTotalQty;
        totalBidOrderCount = nextTotalOrders;
      } else {
        final long nextTotalQty = Math.addExact(totalAskQuantityShares, leavesQuantityShares);
        final long nextTotalOrders = Math.addExact(totalAskOrderCount, 1L);
        totalAskQuantityShares = nextTotalQty;
        totalAskOrderCount = nextTotalOrders;
      }
      final LevelAggregate aggregate = existing != null ? existing : new LevelAggregate();
      aggregate.quantityShares = nextLevelQty;
      aggregate.orderCount = nextLevelOrders;
      if (existing == null) {
        ladder.put(priceUnits, aggregate);
      }
      orders.put(orderId, new RestingOrder(side, priceUnits, leavesQuantityShares));
    }

    void applyMakerFill(UUID orderId, long fillQuantityShares, long resultingLeaves) {
      final RestingOrder maker = orders.get(orderId);
      if (maker == null
          || Math.addExact(resultingLeaves, fillQuantityShares) != maker.leavesQuantityShares()) {
        throw new IllegalStateException(
            "Trade maker is absent or inconsistent with in-memory order book");
      }
      final TreeMap<Long, LevelAggregate> ladder =
          maker.side() == Side.SIDE_BUY ? bids : asks;
      final LevelAggregate aggregate = ladder.get(maker.priceUnits());
      if (aggregate == null || aggregate.quantityShares < fillQuantityShares) {
        throw new IllegalStateException("In-memory price level aggregate is inconsistent");
      }
      aggregate.quantityShares -= fillQuantityShares;
      if (maker.side() == Side.SIDE_BUY) {
        totalBidQuantityShares -= fillQuantityShares;
      } else {
        totalAskQuantityShares -= fillQuantityShares;
      }
      if (resultingLeaves == 0L) {
        orders.remove(orderId);
        aggregate.orderCount--;
        if (maker.side() == Side.SIDE_BUY) {
          totalBidOrderCount--;
        } else {
          totalAskOrderCount--;
        }
        if (aggregate.orderCount == 0L) {
          ladder.remove(maker.priceUnits());
        }
      } else {
        orders.put(orderId, new RestingOrder(maker.side(), maker.priceUnits(), resultingLeaves));
      }
    }

    void remove(UUID orderId, long expectedLeaves) {
      final RestingOrder order = orders.remove(orderId);
      if (order == null || order.leavesQuantityShares() != expectedLeaves) {
        throw new IllegalStateException(
            "Terminal order is absent or inconsistent with in-memory order book");
      }
      final TreeMap<Long, LevelAggregate> ladder =
          order.side() == Side.SIDE_BUY ? bids : asks;
      final LevelAggregate aggregate = ladder.get(order.priceUnits());
      if (aggregate == null || aggregate.quantityShares < expectedLeaves
          || aggregate.orderCount <= 0L) {
        throw new IllegalStateException("In-memory price level aggregate is inconsistent");
      }
      aggregate.quantityShares -= expectedLeaves;
      aggregate.orderCount--;
      if (order.side() == Side.SIDE_BUY) {
        totalBidQuantityShares -= expectedLeaves;
        totalBidOrderCount--;
      } else {
        totalAskQuantityShares -= expectedLeaves;
        totalAskOrderCount--;
      }
      if (aggregate.orderCount == 0L) {
        ladder.remove(order.priceUnits());
      }
    }

    SideDepth bidsDepth() {
      return new SideDepth(topFive(bids), totalBidQuantityShares, totalBidOrderCount);
    }

    SideDepth asksDepth() {
      return new SideDepth(topFive(asks), totalAskQuantityShares, totalAskOrderCount);
    }

    private static List<PriceLevel> topFive(NavigableMap<Long, LevelAggregate> ladder) {
      if (ladder.isEmpty()) {
        return List.of();
      }
      final List<PriceLevel> levels = new ArrayList<>(Math.min(TOP_DEPTH_LIMIT, ladder.size()));
      for (var entry : ladder.entrySet()) {
        levels.add(new PriceLevel(
            entry.getKey(), entry.getValue().quantityShares, entry.getValue().orderCount));
        if (levels.size() == TOP_DEPTH_LIMIT) {
          break;
        }
      }
      return List.copyOf(levels);
    }
  }
}
