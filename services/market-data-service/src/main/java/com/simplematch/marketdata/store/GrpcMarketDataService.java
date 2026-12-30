package com.simplematch.marketdata.store;

import com.google.protobuf.ByteString;
import com.simplematch.marketdata.store.BookSnapshot.Instrument;
import com.simplematch.marketdata.store.JdbcCandleQueryStore.CandleCursor;
import com.simplematch.marketdata.store.JdbcCandleQueryStore.CandlePage;
import com.simplematch.marketdata.store.JdbcCandleQueryStore.CandleQuery;
import com.simplematch.marketdata.store.JdbcCandleQueryStore.Granularity;
import com.simplematch.marketdata.store.JdbcTradeHistoryStore.Completeness;
import com.simplematch.marketdata.store.JdbcTradeHistoryStore.HistoryWindow;
import com.simplematch.marketdata.store.JdbcTradeHistoryStore.PageSpec;
import com.simplematch.marketdata.store.JdbcTradeHistoryStore.TradeCursor;
import com.simplematch.marketdata.store.JdbcTradeHistoryStore.TradePage;
import com.simplematch.marketdata.store.JdbcTradeHistoryStore.TradeQuery;
import com.simplematch.marketdata.store.PublicReferenceCatalog.InstrumentCursor;
import com.simplematch.marketdata.store.PublicReferenceCatalog.InstrumentPage;
import com.simplematch.marketdata.store.PublicReferenceCatalog.InstrumentQuery;
import com.simplematch.proto.v1.VenueInstrument;
import com.simplematch.proto.v1.marketdata.CandleInterval;
import com.simplematch.proto.v1.marketdata.CandlePageCursor;
import com.simplematch.proto.v1.marketdata.GetMarketDataSnapshotRequest;
import com.simplematch.proto.v1.marketdata.HistoryCompleteness;
import com.simplematch.proto.v1.marketdata.InstrumentPageCursor;
import com.simplematch.proto.v1.marketdata.ListCandlesRequest;
import com.simplematch.proto.v1.marketdata.ListCandlesResponse;
import com.simplematch.proto.v1.marketdata.ListInstrumentsRequest;
import com.simplematch.proto.v1.marketdata.ListInstrumentsResponse;
import com.simplematch.proto.v1.marketdata.ListTradesRequest;
import com.simplematch.proto.v1.marketdata.ListTradesResponse;
import com.simplematch.proto.v1.marketdata.MarketDataServiceGrpc;
import com.simplematch.proto.v1.marketdata.MarketDataSnapshot;
import com.simplematch.proto.v1.marketdata.OhlcvCandle;
import com.simplematch.proto.v1.marketdata.PublicInstrumentReference;
import com.simplematch.proto.v1.marketdata.PublicMarketTrade;
import com.simplematch.proto.v1.marketdata.SubscribeMarketDataRequest;
import com.simplematch.proto.v1.marketdata.TradePageCursor;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import org.springframework.dao.DataAccessException;

/** Existing complete-Snapshot and historical Market Data gRPC wire contract. */
public final class GrpcMarketDataService
    extends MarketDataServiceGrpc.MarketDataServiceImplBase {
  private final SnapshotSubscriptionHub subscriptions;
  private final JdbcTradeHistoryStore tradeHistory;
  private final JdbcCandleQueryStore candleQueries;
  private final JdbcBookSnapshotStore snapshotStore;
  private final PublicReferenceCatalog referenceCatalog;

  GrpcMarketDataService(SnapshotSubscriptionHub subscriptions) {
    this(builder(subscriptions));
  }

  private GrpcMarketDataService(Builder builder) {
    this.subscriptions = builder.subscriptions;
    this.tradeHistory = builder.tradeHistory;
    this.candleQueries = builder.candleQueries;
    this.snapshotStore = builder.snapshotStore;
    this.referenceCatalog = builder.referenceCatalog;
  }

  /** Creates a builder for an immutable Market Data gRPC service over live subscriptions. */
  static Builder builder(SnapshotSubscriptionHub subscriptions) {
    return new Builder(subscriptions);
  }

  /** Fluent builder for wiring optional historical, snapshot, and reference read stores. */
  static final class Builder {
    private final SnapshotSubscriptionHub subscriptions;
    private JdbcTradeHistoryStore tradeHistory;
    private JdbcCandleQueryStore candleQueries;
    private JdbcBookSnapshotStore snapshotStore;
    private PublicReferenceCatalog referenceCatalog;

    private Builder(SnapshotSubscriptionHub subscriptions) {
      this.subscriptions = Objects.requireNonNull(subscriptions, "subscriptions");
    }

    Builder tradeHistory(JdbcTradeHistoryStore value) {
      this.tradeHistory = value;
      return this;
    }

    Builder candleQueries(JdbcCandleQueryStore value) {
      this.candleQueries = value;
      return this;
    }

    Builder snapshotStore(JdbcBookSnapshotStore value) {
      this.snapshotStore = value;
      return this;
    }

    Builder referenceCatalog(PublicReferenceCatalog value) {
      this.referenceCatalog = value;
      return this;
    }

    GrpcMarketDataService build() {
      return new GrpcMarketDataService(this);
    }
  }

  @Override
  public void subscribeMarketDataSnapshots(
      SubscribeMarketDataRequest request, StreamObserver<MarketDataSnapshot> responseObserver) {
    if (subscriptions.isClosed()) {
      responseObserver.onError(Status.UNAVAILABLE
          .withDescription("Market Data live stream is unavailable").asRuntimeException());
      return;
    }
    final SnapshotSubscriptionHub.Subscription subscription;
    try {
      final Set<String> symbols = request.getInstrumentsList().stream()
          .map(i -> i.getVenueMic().isBlank()
              ? i.getSymbol() : i.getVenueMic() + ":" + i.getSymbol())
          .collect(Collectors.toSet());
      subscription = subscriptions.subscribe(
          symbols, new GrpcSnapshotSink(responseObserver, referenceCatalog));
    } catch (IllegalArgumentException invalid) {
      responseObserver.onError(Status.INVALID_ARGUMENT
          .withDescription(invalid.getMessage()).asRuntimeException());
      return;
    } catch (IllegalStateException full) {
      final Status status = subscriptions.isClosed()
          ? Status.UNAVAILABLE : Status.RESOURCE_EXHAUSTED;
      responseObserver.onError(status
          .withDescription(full.getMessage()).asRuntimeException());
      return;
    }
    Context.current().addListener(ignored -> subscription.close(), Runnable::run);
  }

  @Override
  public void listTrades(
      ListTradesRequest request, StreamObserver<ListTradesResponse> responseObserver) {
    if (tradeHistory == null) {
      responseObserver.onError(Status.UNAVAILABLE
          .withDescription("Historical trade store is unavailable").asRuntimeException());
      return;
    }
    final TradeQuery query;
    try {
      query = parseTradeQuery(request);
    } catch (IllegalArgumentException invalid) {
      responseObserver.onError(Status.INVALID_ARGUMENT
          .withDescription(invalid.getMessage()).asRuntimeException());
      return;
    }
    final TradePage page;
    try {
      page = tradeHistory.listTrades(query);
    } catch (DataAccessException unavailable) {
      responseObserver.onError(Status.UNAVAILABLE
          .withDescription("Historical trade storage is unavailable").asRuntimeException());
      return;
    }
    responseObserver.onNext(toTradesResponse(page));
    responseObserver.onCompleted();
  }

  @Override
  public void listCandles(
      ListCandlesRequest request, StreamObserver<ListCandlesResponse> responseObserver) {
    if (candleQueries == null) {
      responseObserver.onError(Status.UNAVAILABLE
          .withDescription("Historical candle store is unavailable").asRuntimeException());
      return;
    }
    final CandleQuery query;
    try {
      query = parseCandleQuery(request);
    } catch (IllegalArgumentException invalid) {
      responseObserver.onError(Status.INVALID_ARGUMENT
          .withDescription(invalid.getMessage()).asRuntimeException());
      return;
    }
    final CandlePage page;
    try {
      page = candleQueries.listCandles(query);
    } catch (DataAccessException unavailable) {
      responseObserver.onError(Status.UNAVAILABLE
          .withDescription("Historical candle storage is unavailable").asRuntimeException());
      return;
    }
    responseObserver.onNext(toCandlesResponse(page));
    responseObserver.onCompleted();
  }

  @Override
  public void listInstruments(
      ListInstrumentsRequest request, StreamObserver<ListInstrumentsResponse> responseObserver) {
    if (referenceCatalog == null) {
      responseObserver.onError(Status.UNAVAILABLE
          .withDescription("Public market reference catalog is unavailable")
          .asRuntimeException());
      return;
    }
    final InstrumentQuery query;
    try {
      final LocalDate tradingDay = parseIsoDate(request.getTradingDay(), "trading_day");
      final Optional<String> venue = request.hasVenueMic()
          ? Optional.of(request.getVenueMic()) : Optional.empty();
      final Optional<InstrumentCursor> cursor = request.hasPageCursor()
          ? Optional.of(new InstrumentCursor(
              request.getPageCursor().getVenueMic(), request.getPageCursor().getSymbol()))
          : Optional.empty();
      query = new InstrumentQuery(tradingDay, venue, request.getPageSize(), cursor);
    } catch (IllegalArgumentException invalid) {
      responseObserver.onError(Status.INVALID_ARGUMENT
          .withDescription(invalid.getMessage()).asRuntimeException());
      return;
    }
    final Optional<InstrumentPage> page = referenceCatalog.listInstruments(query);
    if (page.isEmpty()) {
      responseObserver.onError(Status.NOT_FOUND
          .withDescription("No approved market reference catalog for trading day "
              + query.tradingDay())
          .asRuntimeException());
      return;
    }
    responseObserver.onNext(toInstrumentsResponse(page.get()));
    responseObserver.onCompleted();
  }

  @Override
  public void getMarketDataSnapshot(
      GetMarketDataSnapshotRequest request,
      StreamObserver<MarketDataSnapshot> responseObserver) {
    if (snapshotStore == null && referenceCatalog == null) {
      responseObserver.onError(Status.UNAVAILABLE
          .withDescription("Market Data snapshot store is unavailable").asRuntimeException());
      return;
    }
    final Instrument instrument;
    try {
      if (!request.hasInstrument()) {
        throw new IllegalArgumentException("instrument is required");
      }
      instrument = new Instrument(
          request.getInstrument().getVenueMic(), request.getInstrument().getSymbol());
    } catch (IllegalArgumentException invalid) {
      responseObserver.onError(Status.INVALID_ARGUMENT
          .withDescription(invalid.getMessage()).asRuntimeException());
      return;
    }
    final Optional<BookSnapshot> committed;
    try {
      committed = snapshotStore == null
          ? Optional.empty() : snapshotStore.findCommitted(instrument);
    } catch (IllegalStateException unavailable) {
      responseObserver.onError(Status.UNAVAILABLE
          .withDescription("Market Data snapshot storage is unavailable").asRuntimeException());
      return;
    }
    if (committed.isPresent()) {
      responseObserver.onNext(ProtobufBookSnapshotCodec.toProto(committed.get(), referenceCatalog));
      responseObserver.onCompleted();
      return;
    }
    if (referenceCatalog != null && referenceCatalog.find(instrument).isPresent()) {
      final var initial = BookSnapshot.preTrade(referenceCatalog.tradingSessionId(), instrument);
      responseObserver.onNext(ProtobufBookSnapshotCodec.toProto(initial, referenceCatalog));
      responseObserver.onCompleted();
      return;
    }
    responseObserver.onError(Status.NOT_FOUND
        .withDescription("Instrument is not eligible or has no committed snapshot")
        .asRuntimeException());
  }

  private static ListInstrumentsResponse toInstrumentsResponse(InstrumentPage page) {
    final var builder = ListInstrumentsResponse.newBuilder();
    for (var item : page.instruments()) {
      final var band = item.priceBand();
      final var entry = PublicInstrumentReference.newBuilder()
          .setTradingDay(item.tradingDay().toString())
          .setInstrument(VenueInstrument.newBuilder()
              .setVenueMic(item.instrument().venueMic())
              .setSymbol(item.instrument().symbol())
              .build())
          .setMarketRuleId(item.marketRuleId())
          .setReferencePriceUnits(band.referencePriceUnits())
          .setLowerPriceLimitUnits(band.lowerPriceLimitUnits())
          .setUpperPriceLimitUnits(band.upperPriceLimitUnits());
      item.previousClosePriceUnits().ifPresent(entry::setPreviousClosePriceUnits);
      builder.addInstruments(entry.build());
    }
    page.nextCursor().ifPresent(next -> builder.setNextPageCursor(InstrumentPageCursor.newBuilder()
        .setVenueMic(next.venueMic())
        .setSymbol(next.symbol())
        .build()));
    return builder.build();
  }

  private static CandleQuery parseCandleQuery(ListCandlesRequest request) {
    if (!request.hasInstrument()) {
      throw new IllegalArgumentException("instrument is required");
    }
    final var instrument = new Instrument(
        request.getInstrument().getVenueMic(), request.getInstrument().getSymbol());
    final var window = new HistoryWindow(
        parseIsoDate(request.getFromTradingDay(), "from_trading_day"),
        parseIsoDate(request.getToTradingDay(), "to_trading_day"),
        request.hasFromExecutedAtUnixMs()
            ? Optional.of(request.getFromExecutedAtUnixMs()) : Optional.empty(),
        request.hasToExecutedAtUnixMs()
            ? Optional.of(request.getToExecutedAtUnixMs()) : Optional.empty());
    final Optional<CandleCursor> cursor = request.hasPageCursor()
        ? Optional.of(new CandleCursor(
            parseIsoDate(request.getPageCursor().getTradingDay(), "page_cursor.trading_day"),
            request.getPageCursor().getBucketStartUnixMs()))
        : Optional.empty();
    return new CandleQuery(
        instrument,
        parseGranularity(request.getInterval()),
        window,
        new PageSpec<>(request.getPageSize(), cursor));
  }

  private static Granularity parseGranularity(CandleInterval interval) {
    return switch (interval) {
      case CANDLE_INTERVAL_1M -> Granularity.ONE_MINUTE;
      case CANDLE_INTERVAL_5M -> Granularity.FIVE_MINUTES;
      case CANDLE_INTERVAL_15M -> Granularity.FIFTEEN_MINUTES;
      case CANDLE_INTERVAL_30M -> Granularity.THIRTY_MINUTES;
      case CANDLE_INTERVAL_60M -> Granularity.SIXTY_MINUTES;
      case CANDLE_INTERVAL_1D -> Granularity.ONE_DAY;
      case CANDLE_INTERVAL_UNSPECIFIED, UNRECOGNIZED ->
          throw new IllegalArgumentException("interval must be one of 1m, 5m, 15m, 30m, 60m, 1d");
    };
  }

  private static ListCandlesResponse toCandlesResponse(CandlePage page) {
    final var builder = ListCandlesResponse.newBuilder()
        .setCompleteness(toProtoCompleteness(page.completeness()));
    for (var candle : page.candles()) {
      builder.addCandles(OhlcvCandle.newBuilder()
          .setTradingDay(candle.tradingDay().toString())
          .setBucketStartUnixMs(candle.bucketStartUnixMs())
          .setOpenPriceUnits(candle.prices().openPriceUnits())
          .setHighPriceUnits(candle.prices().highPriceUnits())
          .setLowPriceUnits(candle.prices().lowPriceUnits())
          .setClosePriceUnits(candle.prices().closePriceUnits())
          .setVolumeShares(candle.totals().cumulativeVolumeShares())
          .setTurnoverUnits(candle.totals().cumulativeTurnoverUnits().toString())
          .setTradeCount(candle.totals().tradeCount())
          .build());
    }
    page.nextCursor().ifPresent(next -> builder.setNextPageCursor(CandlePageCursor.newBuilder()
        .setTradingDay(next.tradingDay().toString())
        .setBucketStartUnixMs(next.bucketStartUnixMs())
        .build()));
    return builder.build();
  }

  private static TradeQuery parseTradeQuery(ListTradesRequest request) {
    if (!request.hasInstrument()) {
      throw new IllegalArgumentException("instrument is required");
    }
    final var instrument = new Instrument(
        request.getInstrument().getVenueMic(), request.getInstrument().getSymbol());
    final var window = new HistoryWindow(
        parseIsoDate(request.getFromTradingDay(), "from_trading_day"),
        parseIsoDate(request.getToTradingDay(), "to_trading_day"),
        request.hasFromExecutedAtUnixMs()
            ? Optional.of(request.getFromExecutedAtUnixMs()) : Optional.empty(),
        request.hasToExecutedAtUnixMs()
            ? Optional.of(request.getToExecutedAtUnixMs()) : Optional.empty());
    final Optional<TradeCursor> cursor = request.hasPageCursor()
        ? Optional.of(new TradeCursor(
            parseIsoDate(request.getPageCursor().getTradingDay(), "page_cursor.trading_day"),
            request.getPageCursor().getSourceKafkaOffset()))
        : Optional.empty();
    return new TradeQuery(instrument, window, new PageSpec<>(request.getPageSize(), cursor));
  }

  private static LocalDate parseIsoDate(String value, String fieldName) {
    if (value == null || value.isBlank()) {
      throw new IllegalArgumentException(fieldName + " is required");
    }
    try {
      return LocalDate.parse(value);
    } catch (DateTimeParseException invalid) {
      throw new IllegalArgumentException(fieldName + " must be YYYY-MM-DD", invalid);
    }
  }

  private static ListTradesResponse toTradesResponse(TradePage page) {
    final var builder = ListTradesResponse.newBuilder()
        .setCompleteness(toProtoCompleteness(page.completeness()));
    for (var trade : page.trades()) {
      builder.addTrades(PublicMarketTrade.newBuilder()
          .setTradeId(ByteString.copyFrom(trade.tradeId()))
          .setTradingDay(trade.tradingDay().toString())
          .setInstrument(VenueInstrument.newBuilder()
              .setVenueMic(trade.venueMic())
              .setSymbol(trade.symbol())
              .build())
          .setExecutedAtUnixMs(trade.executedAtUnixMs())
          .setPriceUnits(trade.priceUnits())
          .setQuantityShares(trade.quantityShares())
          .setAggressorSide(trade.aggressorSide())
          .setSourcePartitionId(trade.sourcePartitionId())
          .setSourceKafkaOffset(trade.sourceKafkaOffset())
          .build());
    }
    page.nextCursor().ifPresent(next -> builder.setNextPageCursor(TradePageCursor.newBuilder()
        .setTradingDay(next.tradingDay().toString())
        .setSourceKafkaOffset(next.sourceOffset())
        .build()));
    return builder.build();
  }

  static HistoryCompleteness toProtoCompleteness(Completeness completeness) {
    return switch (completeness) {
      case FINALIZED -> HistoryCompleteness.HISTORY_COMPLETENESS_FINALIZED;
      case COMMITTED_PREFIX -> HistoryCompleteness.HISTORY_COMPLETENESS_COMMITTED_PREFIX;
    };
  }

  private static final class GrpcSnapshotSink
      implements SnapshotSubscriptionHub.SnapshotSink {
    private final StreamObserver<MarketDataSnapshot> observer;
    private final PublicReferenceCatalog referenceCatalog;

    private GrpcSnapshotSink(
        StreamObserver<MarketDataSnapshot> observer, PublicReferenceCatalog referenceCatalog) {
      this.observer = observer;
      this.referenceCatalog = referenceCatalog;
    }

    @Override
    public void onNext(BookSnapshot snapshot) {
      observer.onNext(ProtobufBookSnapshotCodec.toProto(snapshot, referenceCatalog));
    }

    @Override
    public void onError(Throwable cause) {
      observer.onError(cause);
    }

    @Override
    public void onCompleted() {
      observer.onCompleted();
    }

    @Override
    public boolean isReady() {
      return !(observer instanceof ServerCallStreamObserver<?> grpc) || grpc.isReady();
    }

    @Override
    public void setOnReadyHandler(Runnable onReady) {
      if (observer instanceof ServerCallStreamObserver<?> grpc) {
        grpc.setOnReadyHandler(onReady);
      }
    }
  }
}
