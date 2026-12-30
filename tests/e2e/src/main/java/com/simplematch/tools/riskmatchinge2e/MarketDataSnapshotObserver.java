package com.simplematch.tools.riskmatchinge2e;

import com.simplematch.proto.v1.VenueInstrument;
import com.simplematch.proto.v1.marketdata.CandleInterval;
import com.simplematch.proto.v1.marketdata.GetMarketDataSnapshotRequest;
import com.simplematch.proto.v1.marketdata.ListCandlesRequest;
import com.simplematch.proto.v1.marketdata.ListCandlesResponse;
import com.simplematch.proto.v1.marketdata.ListTradesRequest;
import com.simplematch.proto.v1.marketdata.ListTradesResponse;
import com.simplematch.proto.v1.marketdata.MarketDataServiceGrpc;
import com.simplematch.proto.v1.marketdata.MarketDataSnapshot;
import com.simplematch.proto.v1.marketdata.SubscribeMarketDataRequest;
import io.grpc.ManagedChannel;
import io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.NettyChannelBuilder;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/** Observes one complete snapshot through the public market-data streaming interface. */
public final class MarketDataSnapshotObserver {
  private MarketDataSnapshotObserver() {}

  /** Network address of the Market Data gRPC endpoint. */
  public record Endpoint(String host, int port) {
    public Endpoint {
      host = requireText(host, "host");
      if (port < 1 || port > 65_535) {
        throw new IllegalArgumentException("port must be between 1 and 65535");
      }
    }
  }

  /** Venue and symbol identifying one Market Data instrument stream. */
  public record Instrument(String venueMic, String symbol) {
    public Instrument {
      venueMic = requireText(venueMic, "venue MIC");
      symbol = requireText(symbol, "symbol");
    }
  }

  /** Trust anchor and client identity for mutually authenticated TLS. */
  public record ClientTlsIdentity(
      Path serverTrust, Path clientCertificate, Path clientPrivateKey) {}

  /** Authenticated transport for the Market Data server; never falls back to plaintext. */
  public static MarketDataSnapshot observeTls(
      Endpoint endpoint, Instrument instrument, Duration timeout, ClientTlsIdentity identity)
      throws IOException {
    final ManagedChannel channel = openTlsChannel(endpoint, instrument, timeout, identity);
    return observeChannel(channel, instrument, timeout);
  }

  /** Queries the current unary public snapshot over mTLS. */
  public static MarketDataSnapshot getSnapshotTls(
      Endpoint endpoint, Instrument instrument, Duration timeout, ClientTlsIdentity identity)
      throws IOException {
    final ManagedChannel channel = openTlsChannel(endpoint, instrument, timeout, identity);
    try {
      return requireCompleteSnapshot(
          MarketDataServiceGrpc.newBlockingStub(channel)
              .withDeadlineAfter(timeout.toMillis(), TimeUnit.MILLISECONDS)
              .getMarketDataSnapshot(
                  GetMarketDataSnapshotRequest.newBuilder()
                      .setInstrument(toProto(instrument))
                      .build()));
    } finally {
      channel.shutdownNow();
    }
  }

  /** Queries historical public trades for one trading day over mTLS. */
  public static ListTradesResponse listTradesTls(
      Endpoint endpoint, DayQuery query, Duration timeout, ClientTlsIdentity identity)
      throws IOException {
    Objects.requireNonNull(query, "query");
    final ManagedChannel channel = openTlsChannel(endpoint, query.instrument(), timeout, identity);
    try {
      return MarketDataServiceGrpc.newBlockingStub(channel)
          .withDeadlineAfter(timeout.toMillis(), TimeUnit.MILLISECONDS)
          .listTrades(
              ListTradesRequest.newBuilder()
                  .setInstrument(toProto(query.instrument()))
                  .setFromTradingDay(query.tradingDay())
                  .setToTradingDay(query.tradingDay())
                  .setPageSize(50)
                  .build());
    } finally {
      channel.shutdownNow();
    }
  }

  /** Queries historical daily OHLCV candles for one trading day over mTLS. */
  public static ListCandlesResponse listDailyCandlesTls(
      Endpoint endpoint, DayQuery query, Duration timeout, ClientTlsIdentity identity)
      throws IOException {
    Objects.requireNonNull(query, "query");
    final ManagedChannel channel = openTlsChannel(endpoint, query.instrument(), timeout, identity);
    try {
      return MarketDataServiceGrpc.newBlockingStub(channel)
          .withDeadlineAfter(timeout.toMillis(), TimeUnit.MILLISECONDS)
          .listCandles(
              ListCandlesRequest.newBuilder()
                  .setInstrument(toProto(query.instrument()))
                  .setInterval(CandleInterval.CANDLE_INTERVAL_1D)
                  .setFromTradingDay(query.tradingDay())
                  .setToTradingDay(query.tradingDay())
                  .setPageSize(50)
                  .build());
    } finally {
      channel.shutdownNow();
    }
  }

  /** Instrument and trading day selector for historical Market Data queries. */
  public record DayQuery(Instrument instrument, String tradingDay) {
    /** Validates non-null instrument and non-blank trading day. */
    public DayQuery {
      Objects.requireNonNull(instrument, "instrument");
      tradingDay = requireText(tradingDay, "tradingDay");
    }
  }

  private static ManagedChannel openTlsChannel(
      Endpoint endpoint, Instrument instrument, Duration timeout, ClientTlsIdentity identity)
      throws IOException {
    Objects.requireNonNull(endpoint, "endpoint");
    Objects.requireNonNull(instrument, "instrument");
    Objects.requireNonNull(identity, "identity");
    validateTimeout(timeout);
    final var ssl = GrpcSslContexts.forClient()
        .trustManager(Objects.requireNonNull(identity.serverTrust(), "server trust").toFile())
        .keyManager(Objects.requireNonNull(identity.clientCertificate(), "client certificate")
            .toFile(),
            Objects.requireNonNull(identity.clientPrivateKey(), "client private key").toFile())
        .build();
    return NettyChannelBuilder.forAddress(endpoint.host(), endpoint.port())
        .sslContext(ssl).build();
  }

  private static VenueInstrument toProto(Instrument instrument) {
    return VenueInstrument.newBuilder()
        .setVenueMic(instrument.venueMic())
        .setSymbol(instrument.symbol())
        .build();
  }

  private static MarketDataSnapshot observeChannel(
      ManagedChannel channel, Instrument instrument, Duration timeout) {
    try {
      final SubscribeMarketDataRequest request =
          SubscribeMarketDataRequest.newBuilder()
              .addInstruments(
                  VenueInstrument.newBuilder()
                      .setVenueMic(instrument.venueMic())
                      .setSymbol(instrument.symbol())
                      .build())
              .build();
      final var snapshots =
          MarketDataServiceGrpc.newBlockingStub(channel)
              .withDeadlineAfter(timeout.toMillis(), TimeUnit.MILLISECONDS)
              .subscribeMarketDataSnapshots(request);
      while (snapshots.hasNext()) {
        final MarketDataSnapshot snapshot = snapshots.next();
        if (matches(snapshot, instrument)) {
          return requireCompleteSnapshot(snapshot);
        }
      }
      throw new IllegalStateException(
          "market-data stream completed before a snapshot was observed");
    } finally {
      channel.shutdownNow();
    }
  }

  private static String requireText(String value, String field) {
    if (value == null || value.isBlank()) {
      throw new IllegalArgumentException(field + " is required");
    }
    return value;
  }

  private static void validateTimeout(Duration timeout) {
    Objects.requireNonNull(timeout, "timeout");
    if (timeout.isZero() || timeout.isNegative()) {
      throw new IllegalArgumentException("timeout must be positive");
    }
  }

  private static boolean matches(MarketDataSnapshot snapshot, Instrument instrument) {
    return instrument.venueMic().equals(snapshot.getInstrument().getVenueMic())
        && instrument.symbol().equals(snapshot.getInstrument().getSymbol());
  }

  private static MarketDataSnapshot requireCompleteSnapshot(MarketDataSnapshot snapshot) {
    if (!snapshot.getIsSnapshot()) {
      throw new IllegalStateException("market-data stream returned a delta before a snapshot");
    }
    return snapshot;
  }
}
