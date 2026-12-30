package com.simplematch.marketdata.store;

import io.grpc.Server;
import io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.NettyServerBuilder;
import io.micrometer.core.instrument.binder.grpc.ObservationGrpcServerInterceptor;
import io.micrometer.observation.ObservationRegistry;
import io.netty.handler.ssl.ClientAuth;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/** Owns an authenticated Market Data gRPC listener and its subscription lifetime. */
final class GrpcMarketDataServer implements AutoCloseable {
  static final Duration DEFAULT_SHUTDOWN_TIMEOUT = Duration.ofSeconds(5);

  private final Server server;
  private final SnapshotSubscriptionHub subscriptions;
  private final Duration shutdownTimeout;

  private GrpcMarketDataServer(
      Server server, SnapshotSubscriptionHub subscriptions, Duration shutdownTimeout) {
    this.server = server;
    this.subscriptions = subscriptions;
    this.shutdownTimeout = shutdownTimeout;
  }

  /** Server and client-trust PEM paths required for mutual TLS. */
  record TlsIdentity(Path certificate, Path privateKey, Path trustCertificate) {
    TlsIdentity {
      Objects.requireNonNull(certificate, "server certificate");
      Objects.requireNonNull(privateKey, "server key");
      Objects.requireNonNull(trustCertificate, "trusted client CA");
    }
  }

  /** Starts a builder for an mTLS Market Data gRPC server; plaintext mode is forbidden. */
  static Builder builder(TlsIdentity tls, SnapshotSubscriptionHub subscriptions) {
    return new Builder(tls, subscriptions);
  }

  /** Fluent builder for starting a mutual-TLS Market Data gRPC listener. */
  static final class Builder {
    private final TlsIdentity tls;
    private final SnapshotSubscriptionHub subscriptions;
    private int port;
    private GrpcMarketDataService service;
    private ObservationRegistry observationRegistry = ObservationRegistry.NOOP;
    private Duration shutdownTimeout = DEFAULT_SHUTDOWN_TIMEOUT;

    private Builder(TlsIdentity tls, SnapshotSubscriptionHub subscriptions) {
      this.tls = Objects.requireNonNull(tls, "tls");
      this.subscriptions = Objects.requireNonNull(subscriptions, "subscriptions");
    }

    Builder port(int value) {
      if (value < 0 || value > 65535) {
        throw new IllegalArgumentException("gRPC listener port is invalid");
      }
      this.port = value;
      return this;
    }

    Builder service(GrpcMarketDataService value) {
      this.service = Objects.requireNonNull(value, "service");
      return this;
    }

    Builder observationRegistry(ObservationRegistry value) {
      this.observationRegistry = Objects.requireNonNull(value, "observationRegistry");
      return this;
    }

    Builder shutdownTimeout(Duration value) {
      if (value == null || value.isZero() || value.isNegative()) {
        throw new IllegalArgumentException("gRPC shutdown timeout must be positive");
      }
      this.shutdownTimeout = value;
      return this;
    }

    GrpcMarketDataServer start() throws IOException {
      final GrpcMarketDataService activeService =
          service == null ? new GrpcMarketDataService(subscriptions) : service;
      final var ssl = GrpcSslContexts.forServer(
              tls.certificate().toFile(), tls.privateKey().toFile())
          .trustManager(tls.trustCertificate().toFile())
          .clientAuth(ClientAuth.REQUIRE).build();
      final var serverBuilder = NettyServerBuilder.forPort(port).sslContext(ssl)
          .addService(activeService);
      if (!ObservationRegistry.NOOP.equals(observationRegistry)) {
        serverBuilder.intercept(new ObservationGrpcServerInterceptor(observationRegistry));
      }
      final var server = serverBuilder.build().start();
      return new GrpcMarketDataServer(server, subscriptions, shutdownTimeout);
    }
  }

  int port() {
    return server.getPort();
  }

  @Override
  public void close() {
    subscriptions.close();
    server.shutdownNow();
    try {
      if (!server.awaitTermination(shutdownTimeout.toMillis(), TimeUnit.MILLISECONDS)) {
        throw new IllegalStateException("Market Data gRPC listener did not terminate");
      }
      subscriptions.awaitTermination(shutdownTimeout);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("Market Data gRPC shutdown was interrupted", interrupted);
    }
  }
}
