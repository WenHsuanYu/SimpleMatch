package com.simplematch.marketdata.store;

import com.simplematch.marketdata.store.BookSnapshot.Instrument;
import com.simplematch.marketdata.store.JdbcSourceLedger.SourceRecord;
import com.simplematch.proto.v1.Side;
import com.simplematch.proto.v1.matching.MatchingEvent;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import javax.sql.DataSource;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;

/**
 * Durable anonymized public market trade history store backed by PostgreSQL.
 *
 * <p>Appends one public trade row per {@code TradeExecuted} inside the projection transaction and
 * serves bounded keyset-paginated queries ordered strictly by {@code (trading_day, source_offset)}.
 */
final class JdbcTradeHistoryStore {
  static final int MAX_PAGE_SIZE = 1000;
  static final long MAX_DAY_SPAN_INCLUSIVE = 366L;

  private final JdbcClient jdbcClient;
  private final int queryTimeoutSeconds;

  JdbcTradeHistoryStore(DataSource dataSource) {
    this(dataSource, JdbcTransactionDeadline.DEFAULT_QUERY_TIMEOUT);
  }

  JdbcTradeHistoryStore(DataSource dataSource, Duration queryTimeout) {
    this.jdbcClient = JdbcClient.create(Objects.requireNonNull(dataSource, "dataSource"));
    this.queryTimeoutSeconds = JdbcTransactionDeadline.toQueryTimeoutSeconds(queryTimeout);
  }

  /** Bounded inclusive trading-day window with optional UTC execution-time bounds. */
  record HistoryWindow(
      LocalDate fromTradingDay,
      LocalDate toTradingDay,
      Optional<Long> fromExecutedAtUnixMs,
      Optional<Long> toExecutedAtUnixMs) {
    HistoryWindow {
      Objects.requireNonNull(fromTradingDay, "from_trading_day is required");
      Objects.requireNonNull(toTradingDay, "to_trading_day is required");
      if (fromTradingDay.isAfter(toTradingDay)) {
        throw new IllegalArgumentException("from_trading_day must not be after to_trading_day");
      }
      if (ChronoUnit.DAYS.between(fromTradingDay, toTradingDay) + 1L > MAX_DAY_SPAN_INCLUSIVE) {
        throw new IllegalArgumentException(
            "Trading day range exceeds maximum of " + MAX_DAY_SPAN_INCLUSIVE + " days");
      }
      Objects.requireNonNull(fromExecutedAtUnixMs, "fromExecutedAtUnixMs");
      Objects.requireNonNull(toExecutedAtUnixMs, "toExecutedAtUnixMs");
      if (fromExecutedAtUnixMs.isPresent() && fromExecutedAtUnixMs.get() < 0) {
        throw new IllegalArgumentException("from_executed_at_unix_ms must not be negative");
      }
      if (toExecutedAtUnixMs.isPresent() && toExecutedAtUnixMs.get() < 0) {
        throw new IllegalArgumentException("to_executed_at_unix_ms must not be negative");
      }
      if (fromExecutedAtUnixMs.isPresent() && toExecutedAtUnixMs.isPresent()
          && fromExecutedAtUnixMs.get() > toExecutedAtUnixMs.get()) {
        throw new IllegalArgumentException(
            "from_executed_at_unix_ms must not exceed to_executed_at_unix_ms");
      }
    }

    void requireCursorDayInWindow(LocalDate cursorDay) {
      if (cursorDay.isBefore(fromTradingDay) || cursorDay.isAfter(toTradingDay)) {
        throw new IllegalArgumentException(
            "page_cursor trading_day must lie within [from_trading_day, to_trading_day]");
      }
    }
  }

  /** Validated bounded page size and optional keyset cursor. */
  record PageSpec<C>(int pageSize, Optional<C> cursor) {
    PageSpec {
      if (pageSize <= 0 || pageSize > MAX_PAGE_SIZE) {
        throw new IllegalArgumentException(
            "page_size must be between 1 and " + MAX_PAGE_SIZE);
      }
      Objects.requireNonNull(cursor, "cursor");
    }
  }

  /** Validated bounded query over anonymized public market trades. */
  record TradeQuery(Instrument instrument, HistoryWindow window, PageSpec<TradeCursor> page) {
    TradeQuery {
      Objects.requireNonNull(instrument, "instrument");
      Objects.requireNonNull(window, "window");
      Objects.requireNonNull(page, "page");
      page.cursor().ifPresent(cursor -> window.requireCursorDayInWindow(cursor.tradingDay()));
    }
  }

  /** Native keyset cursor on exact authoritative source order within each approved day. */
  record TradeCursor(LocalDate tradingDay, long sourceOffset) {
    TradeCursor {
      Objects.requireNonNull(tradingDay, "cursor trading_day is required");
      if (sourceOffset < 0) {
        throw new IllegalArgumentException("cursor source_kafka_offset must not be negative");
      }
    }
  }

  /** Executed trade price, quantity, side, and authoritative UTC timestamp. */
  record TradeFacts(
      long executedAtUnixMs, long priceUnits, long quantityShares, Side aggressorSide) {}

  /** Authoritative trading day and Kafka coordinates for one public trade row. */
  record TradeSource(LocalDate tradingDay, int partitionId, long kafkaOffset) {}

  /** One anonymized public market trade row. */
  static final class PublicTrade {
    private final byte[] tradeId;
    private final Instrument instrument;
    private final TradeFacts facts;
    private final TradeSource source;

    PublicTrade(
        byte[] tradeId,
        Instrument instrument,
        TradeFacts facts,
        TradeSource source) {
      this.tradeId = tradeId.clone();
      this.instrument = instrument;
      this.facts = facts;
      this.source = source;
    }

    byte[] tradeId() {
      return tradeId.clone();
    }

    LocalDate tradingDay() {
      return source.tradingDay();
    }

    String venueMic() {
      return instrument.venueMic();
    }

    String symbol() {
      return instrument.symbol();
    }

    long executedAtUnixMs() {
      return facts.executedAtUnixMs();
    }

    long priceUnits() {
      return facts.priceUnits();
    }

    long quantityShares() {
      return facts.quantityShares();
    }

    Side aggressorSide() {
      return facts.aggressorSide();
    }

    int sourcePartitionId() {
      return source.partitionId();
    }

    long sourceKafkaOffset() {
      return source.kafkaOffset();
    }
  }

  /** Truthful completeness of historical market data in a queried trading-day range. */
  enum Completeness {
    FINALIZED,
    COMMITTED_PREFIX
  }

  /** Bounded page of public market trades with optional next cursor and completeness verdict. */
  record TradePage(
      List<PublicTrade> trades,
      Optional<TradeCursor> nextCursor,
      Completeness completeness) {}

  /** Appends one anonymized public market trade inside the caller's PostgreSQL transaction. */
  static void insertTrade(Connection transaction, SourceRecord source, MatchingEvent event) {
    final var trade = event.getTradeExecuted();
    final JdbcClient db = JdbcClient.create(new SingleConnectionDataSource(transaction, true));
    final String eventsTopicId = readEventsTopicId(db, source);
    final int inserted =
        db.sql(
                """
                INSERT INTO market_data.market_data_trades (
                  event_id, trading_day, trading_session_id, venue_mic, symbol,
                  executed_at_unix_ms, price_units, quantity_shares, aggressor_side,
                  source_topic_id, source_partition_id, source_offset_value,
                  source_input_offset, generation_id
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """)
            .params(
                source.eventId(),
                source.generation().artifactDay(),
                source.generation().tradingSessionId(),
                trade.getInstrument().getVenueMic(),
                trade.getInstrument().getSymbol(),
                trade.getExecutedAtUnixMs(),
                trade.getPriceUnits(),
                trade.getQuantityShares(),
                JdbcBookMutation.sideCode(trade.getAggressorSide()),
                eventsTopicId,
                source.partition(),
                source.offset(),
                source.sourceInputOffset(),
                source.generation().id())
            .update();
    if (inserted != 1) {
      throw new IllegalStateException("Public market trade insert did not persist one row");
    }
  }

  /** Returns one bounded, source-ordered page of public market trades from PostgreSQL. */
  TradePage listTrades(TradeQuery query) {
    Objects.requireNonNull(query, "query");
    final HistoryWindow window = query.window();
    final PageSpec<TradeCursor> pageSpec = query.page();
    final var sql = new StringBuilder(
        """
        SELECT event_id, trading_day, venue_mic, symbol, executed_at_unix_ms,
               price_units, quantity_shares, aggressor_side,
               source_partition_id, source_offset_value
        FROM market_data.market_data_trades
        WHERE trading_day BETWEEN :fromDay AND :toDay
          AND venue_mic = :venueMic
          AND symbol = :symbol
        """);
    if (window.fromExecutedAtUnixMs().isPresent()) {
      sql.append("  AND executed_at_unix_ms >= :fromExecutedAt\n");
    }
    if (window.toExecutedAtUnixMs().isPresent()) {
      sql.append("  AND executed_at_unix_ms <= :toExecutedAt\n");
    }
    if (pageSpec.cursor().isPresent()) {
      sql.append("  AND (trading_day, source_offset_value) > (:cursorDay, :cursorOffset)\n");
    }
    sql.append(
        """
        ORDER BY trading_day ASC, source_offset_value ASC
        LIMIT :fetchLimit
        """);

    var statement = jdbcClient.sql(sql.toString())
        .param("fromDay", window.fromTradingDay())
        .param("toDay", window.toTradingDay())
        .param("venueMic", query.instrument().venueMic())
        .param("symbol", query.instrument().symbol())
        .param("fetchLimit", pageSpec.pageSize() + 1)
        .withQueryTimeout(queryTimeoutSeconds);
    if (window.fromExecutedAtUnixMs().isPresent()) {
      statement = statement.param("fromExecutedAt", window.fromExecutedAtUnixMs().get());
    }
    if (window.toExecutedAtUnixMs().isPresent()) {
      statement = statement.param("toExecutedAt", window.toExecutedAtUnixMs().get());
    }
    if (pageSpec.cursor().isPresent()) {
      statement = statement
          .param("cursorDay", pageSpec.cursor().get().tradingDay())
          .param("cursorOffset", pageSpec.cursor().get().sourceOffset());
    }

    final List<PublicTrade> fetched = statement.query(JdbcTradeHistoryStore::mapTrade).list();
    final boolean hasMore = fetched.size() > pageSpec.pageSize();
    final List<PublicTrade> page = hasMore
        ? List.copyOf(fetched.subList(0, pageSpec.pageSize()))
        : List.copyOf(fetched);
    final Optional<TradeCursor> nextCursor = hasMore
        ? Optional.of(new TradeCursor(
            page.getLast().tradingDay(), page.getLast().sourceKafkaOffset()))
        : Optional.empty();
    final Completeness completeness = evaluateCompleteness(query.instrument(), window);
    return new TradePage(page, nextCursor, completeness);
  }

  /** Evaluates whether the queried trading-day range is durably finalized in PostgreSQL. */
  Completeness evaluateCompleteness(Instrument instrument, HistoryWindow window) {
    final LocalDate fromDay = window.fromTradingDay();
    final LocalDate toDay = window.toTradingDay();
    final Set<LocalDate> completedDays = new LinkedHashSet<>(
        jdbcClient.sql(
                """
                SELECT trading_day
                FROM market_data.market_data_completed_days
                WHERE trading_day BETWEEN :fromDay AND :toDay
                """)
            .param("fromDay", fromDay)
            .param("toDay", toDay)
            .withQueryTimeout(queryTimeoutSeconds)
            .query(LocalDate.class)
            .list());
    if (completedDays.isEmpty()) {
      return Completeness.COMMITTED_PREFIX;
    }
    final Optional<LocalDate> activeDay = jdbcClient.sql(
            "SELECT artifact_day FROM market_data.market_data_generation WHERE singleton = TRUE")
        .withQueryTimeout(queryTimeoutSeconds)
        .query(LocalDate.class)
        .optional();
    if (activeDay.isPresent()
        && !activeDay.get().isBefore(fromDay)
        && !activeDay.get().isAfter(toDay)
        && !completedDays.contains(activeDay.get())) {
      return Completeness.COMMITTED_PREFIX;
    }
    final boolean hasUncompletedTradeDay = Boolean.TRUE.equals(
        jdbcClient.sql(
                """
                SELECT EXISTS (
                  SELECT 1
                  FROM market_data.market_data_trades t
                  WHERE t.trading_day BETWEEN :fromDay AND :toDay
                    AND t.venue_mic = :venueMic
                    AND t.symbol = :symbol
                    AND NOT EXISTS (
                      SELECT 1
                      FROM market_data.market_data_completed_days c
                      WHERE c.trading_day = t.trading_day
                    )
                )
                """)
            .param("fromDay", fromDay)
            .param("toDay", toDay)
            .param("venueMic", instrument.venueMic())
            .param("symbol", instrument.symbol())
            .withQueryTimeout(queryTimeoutSeconds)
            .query(Boolean.class)
            .single());
    return hasUncompletedTradeDay ? Completeness.COMMITTED_PREFIX : Completeness.FINALIZED;
  }

  private static String readEventsTopicId(JdbcClient db, SourceRecord source) {
    return db.sql(
            """
            SELECT events_topic_id
            FROM market_data.market_data_generation
            WHERE singleton = TRUE AND generation_id = ?
            """)
        .param(source.generation().id())
        .query(String.class)
        .optional()
        .orElseThrow(
            () ->
                new IllegalStateException(
                    "Pinned source generation is missing for trade history"));
  }

  private static PublicTrade mapTrade(ResultSet rows, int ignored) throws SQLException {
    final String sideCode = rows.getString(8);
    final Side aggressorSide = switch (sideCode) {
      case "B" -> Side.SIDE_BUY;
      case "S" -> Side.SIDE_SELL;
      default -> throw new IllegalStateException("Invalid stored aggressor_side: " + sideCode);
    };
    return new PublicTrade(
        rows.getBytes(1),
        new Instrument(rows.getString(3), rows.getString(4)),
        new TradeFacts(rows.getLong(5), rows.getLong(6), rows.getLong(7), aggressorSide),
        new TradeSource(rows.getObject(2, LocalDate.class), rows.getInt(9), rows.getLong(10)));
  }
}
