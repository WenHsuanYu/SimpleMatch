package com.simplematch.marketdata.store;

import com.simplematch.marketdata.store.BookSnapshot.DayTotals;
import com.simplematch.marketdata.store.BookSnapshot.Instrument;
import com.simplematch.marketdata.store.JdbcTradeHistoryStore.Completeness;
import com.simplematch.marketdata.store.JdbcTradeHistoryStore.HistoryWindow;
import com.simplematch.marketdata.store.JdbcTradeHistoryStore.PageSpec;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.LocalDate;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import javax.sql.DataSource;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Native PostgreSQL 18.4 historical OHLCV candle query store over {@code market_data_trades}.
 *
 * <p>Locks the covering index prefix {@code (trading_day, venue_mic, symbol)}, aligns buckets to
 * {@code Asia/Taipei} scoped to {@code trading_day}, computes source-ordered Open/Close in single-pass
 * {@code O(1)} bucket memory via PostgreSQL 18 {@code MIN/MAX(ARRAY[source_offset_value, price_units])},
 * and never fabricates empty buckets.
 */
final class JdbcCandleQueryStore {
  private final JdbcClient jdbcClient;
  private final JdbcTradeHistoryStore tradeHistory;
  private final int queryTimeoutSeconds;

  JdbcCandleQueryStore(DataSource dataSource, JdbcTradeHistoryStore tradeHistory) {
    this(dataSource, tradeHistory, JdbcTransactionDeadline.DEFAULT_QUERY_TIMEOUT);
  }

  JdbcCandleQueryStore(
      DataSource dataSource, JdbcTradeHistoryStore tradeHistory, Duration queryTimeout) {
    this.jdbcClient = JdbcClient.create(Objects.requireNonNull(dataSource, "dataSource"));
    this.tradeHistory = Objects.requireNonNull(tradeHistory, "tradeHistory");
    this.queryTimeoutSeconds = JdbcTransactionDeadline.toQueryTimeoutSeconds(queryTimeout);
  }

  /** Supported OHLCV candle granularities aligned to Asia/Taipei (+08:00, fixed offset, no DST). */
  enum Granularity {
    ONE_MINUTE(60_000L),
    FIVE_MINUTES(5 * 60_000L),
    FIFTEEN_MINUTES(15 * 60_000L),
    THIRTY_MINUTES(30 * 60_000L),
    SIXTY_MINUTES(60 * 60_000L),
    ONE_DAY(0L);

    private final long bucketMillis;

    Granularity(long bucketMillis) {
      this.bucketMillis = bucketMillis;
    }

    boolean isDaily() {
      return this == ONE_DAY;
    }

    long bucketMillis() {
      return bucketMillis;
    }
  }

  /** Native keyset cursor on exact (trading_day, bucket_start_unix_ms) candle order. */
  record CandleCursor(LocalDate tradingDay, long bucketStartUnixMs) {
    CandleCursor {
      Objects.requireNonNull(tradingDay, "cursor trading_day is required");
      if (bucketStartUnixMs < 0) {
        throw new IllegalArgumentException("cursor bucket_start_unix_ms must not be negative");
      }
    }
  }

  /** Validated bounded query over historical OHLCV candles. */
  record CandleQuery(
      Instrument instrument,
      Granularity granularity,
      HistoryWindow window,
      PageSpec<CandleCursor> page) {
    CandleQuery {
      Objects.requireNonNull(instrument, "instrument");
      Objects.requireNonNull(granularity, "interval is required");
      Objects.requireNonNull(window, "window");
      Objects.requireNonNull(page, "page");
      page.cursor().ifPresent(cursor -> window.requireCursorDayInWindow(cursor.tradingDay()));
    }
  }

  /** Ordered open/high/low/close trade prices for one non-empty candle bucket. */
  record Ohlc(
      long openPriceUnits, long highPriceUnits, long lowPriceUnits, long closePriceUnits) {
    Ohlc {
      if (openPriceUnits <= 0 || highPriceUnits <= 0 || lowPriceUnits <= 0 || closePriceUnits <= 0
          || highPriceUnits < lowPriceUnits
          || openPriceUnits < lowPriceUnits || openPriceUnits > highPriceUnits
          || closePriceUnits < lowPriceUnits || closePriceUnits > highPriceUnits) {
        throw new IllegalArgumentException("Candle OHLC prices are invalid");
      }
    }
  }

  /** One aggregated OHLCV candle backed by at least one real trade. */
  record Candle(LocalDate tradingDay, long bucketStartUnixMs, Ohlc prices, DayTotals totals) {
    Candle {
      Objects.requireNonNull(tradingDay, "tradingDay");
      Objects.requireNonNull(prices, "prices");
      Objects.requireNonNull(totals, "totals");
      if (totals.tradeCount() <= 0) {
        throw new IllegalArgumentException("Candle must be backed by at least one real trade");
      }
    }
  }

  /** Bounded page of historical OHLCV candles with optional next cursor and completeness. */
  record CandlePage(
      List<Candle> candles,
      Optional<CandleCursor> nextCursor,
      Completeness completeness) {}

  /** Queries historical OHLCV candles directly from PostgreSQL without empty-bucket fabrication. */
  CandlePage listCandles(CandleQuery query) {
    Objects.requireNonNull(query, "query");
    final HistoryWindow window = query.window();
    final PageSpec<CandleCursor> pageSpec = query.page();
    final String bucketExpression = query.granularity().isDaily()
        ? "(EXTRACT(EPOCH FROM (trading_day::timestamp AT TIME ZONE 'Asia/Taipei'))::bigint * 1000)"
        : "((executed_at_unix_ms / :bucketMs) * :bucketMs)";

    final var sql = new StringBuilder()
        .append("SELECT trading_day,\n")
        .append("       bucket_start_unix_ms,\n")
        .append("       (MIN(ARRAY[source_offset_value, price_units]))[2] AS open_price_units,\n")
        .append("       MAX(price_units) AS high_price_units,\n")
        .append("       MIN(price_units) AS low_price_units,\n")
        .append("       (MAX(ARRAY[source_offset_value, price_units]))[2] AS close_price_units,\n")
        .append("       SUM(quantity_shares) AS volume_shares,\n")
        .append("       SUM(price_units::numeric * quantity_shares::numeric) AS turnover_units,\n")
        .append("       COUNT(*) AS trade_count\n")
        .append("FROM (\n")
        .append("  SELECT trading_day,\n")
        .append("         ").append(bucketExpression).append(" AS bucket_start_unix_ms,\n")
        .append("         source_offset_value,\n")
        .append("         price_units,\n")
        .append("         quantity_shares\n")
        .append("  FROM market_data.market_data_trades\n")
        .append("  WHERE trading_day BETWEEN :fromDay AND :toDay\n")
        .append("    AND venue_mic = :venueMic\n")
        .append("    AND symbol = :symbol\n");
    if (window.fromExecutedAtUnixMs().isPresent()) {
      sql.append("    AND executed_at_unix_ms >= :fromExecutedAt\n");
    }
    if (window.toExecutedAtUnixMs().isPresent()) {
      sql.append("    AND executed_at_unix_ms <= :toExecutedAt\n");
    }
    sql.append(
        """
        ) AS bucketed
        GROUP BY trading_day, bucket_start_unix_ms
        """);
    if (pageSpec.cursor().isPresent()) {
      sql.append("HAVING (trading_day, bucket_start_unix_ms) > (:cursorDay, :cursorBucket)\n");
    }
    sql.append(
        """
        ORDER BY trading_day ASC, bucket_start_unix_ms ASC
        LIMIT :fetchLimit
        """);

    var statement = jdbcClient.sql(sql.toString())
        .param("fromDay", window.fromTradingDay())
        .param("toDay", window.toTradingDay())
        .param("venueMic", query.instrument().venueMic())
        .param("symbol", query.instrument().symbol())
        .param("fetchLimit", pageSpec.pageSize() + 1)
        .withQueryTimeout(queryTimeoutSeconds);
    if (!query.granularity().isDaily()) {
      statement = statement.param("bucketMs", query.granularity().bucketMillis());
    }
    if (window.fromExecutedAtUnixMs().isPresent()) {
      statement = statement.param("fromExecutedAt", window.fromExecutedAtUnixMs().get());
    }
    if (window.toExecutedAtUnixMs().isPresent()) {
      statement = statement.param("toExecutedAt", window.toExecutedAtUnixMs().get());
    }
    if (pageSpec.cursor().isPresent()) {
      statement = statement
          .param("cursorDay", pageSpec.cursor().get().tradingDay())
          .param("cursorBucket", pageSpec.cursor().get().bucketStartUnixMs());
    }

    final List<Candle> fetched = statement.query(JdbcCandleQueryStore::mapCandle).list();
    final boolean hasMore = fetched.size() > pageSpec.pageSize();
    final List<Candle> page = hasMore
        ? List.copyOf(fetched.subList(0, pageSpec.pageSize()))
        : List.copyOf(fetched);
    final Optional<CandleCursor> nextCursor = hasMore
        ? Optional.of(new CandleCursor(
            page.getLast().tradingDay(), page.getLast().bucketStartUnixMs()))
        : Optional.empty();
    final Completeness completeness = tradeHistory.evaluateCompleteness(query.instrument(), window);
    return new CandlePage(page, nextCursor, completeness);
  }

  private static Candle mapCandle(ResultSet rows, int ignored) throws SQLException {
    return new Candle(
        rows.getObject(1, LocalDate.class),
        rows.getLong(2),
        new Ohlc(rows.getLong(3), rows.getLong(4), rows.getLong(5), rows.getLong(6)),
        new DayTotals(
            rows.getBigDecimal(7).longValueExact(),
            rows.getBigDecimal(8).toBigIntegerExact(),
            rows.getLong(9)));
  }
}
