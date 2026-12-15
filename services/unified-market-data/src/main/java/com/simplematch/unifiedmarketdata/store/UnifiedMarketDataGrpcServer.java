package com.simplematch.unifiedmarketdata.store;

import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/** Owns an authenticated Unified Market Data gRPC listener and its subscription lifetime. */
final class UnifiedMarketDataGrpcServer implements AutoCloseable {
  private final Server server;
  private final UnifiedSnapshotSubscriptions subscriptions;

  private UnifiedMarketDataGrpcServer(Server server, UnifiedSnapshotSubscriptions subscriptions) {
    this.server = server;
    this.subscriptions = subscriptions;
  }

  /** Requires mutual TLS; there is deliberately no plaintext runtime mode. */
  static UnifiedMarketDataGrpcServer start(int port, Path certificate, Path privateKey,
      Path trustCertificate, UnifiedSnapshotSubscriptions subscriptions,
      UnifiedRuntimeTelemetry telemetry) throws IOException {
    if (port < 0 || port > 65535) {
      throw new IllegalArgumentException("gRPC listener port is invalid");
    }
    Objects.requireNonNull(subscriptions, "subscriptions");
    final var ssl = GrpcSslContexts.forServer(
            Objects.requireNonNull(certificate, "certificate").toFile(),
            Objects.requireNonNull(privateKey, "private key").toFile())
        .trustManager(Objects.requireNonNull(trustCertificate, "trusted client CA").toFile())
        .clientAuth(ClientAuth.REQUIRE).build();
    final var builder = NettyServerBuilder.forPort(port).sslContext(ssl)
        .addService(new UnifiedMarketDataGrpcService(subscriptions));
    if (telemetry != null) {
      telemetry.instrument(builder);
    }
    final var server = builder.build().start();
    return new UnifiedMarketDataGrpcServer(server, subscriptions);
  }

  int port() {
    return server.getPort();
  }

  @Override
  public void close() {
    subscriptions.close();
    server.shutdownNow();
    try {
      if (!server.awaitTermination(5, TimeUnit.SECONDS)) {
        throw new IllegalStateException("Market Data gRPC listener did not terminate");
      }
      subscriptions.awaitTermination(Duration.ofSeconds(5));
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("Market Data gRPC shutdown was interrupted", interrupted);
    }
  }
}
