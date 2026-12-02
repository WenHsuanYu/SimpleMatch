package com.simplematch.marketdataprojection.unified.grpc;

import com.simplematch.config.GrpcProperties;
import com.simplematch.marketdatastreamer.stream.MarketDataGrpcService;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth;
import java.io.File;
import java.io.IOException;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import org.springframework.context.SmartLifecycle;

/** Starts and shuts down the Local Unified Market Data gRPC endpoint with the Spring context. */
public final class UnifiedMarketDataGrpcServer implements SmartLifecycle {
  private static final int SHUTDOWN_SECONDS = 5;

  private final int port;
  private final GrpcProperties.SecurityProperties security;
  private final MarketDataGrpcService service;
  private volatile Server server;

  /** Preserves the platform gRPC mTLS policy for the standalone Local service. */
  public UnifiedMarketDataGrpcServer(
      int port, GrpcProperties properties, MarketDataGrpcService service) {
    if (port < 0 || port > 65_535) {
      throw new IllegalArgumentException("Unified Market Data gRPC port is invalid");
    }
    this.port = port;
    this.security = Objects.requireNonNull(properties, "properties").security();
    this.service = Objects.requireNonNull(service, "service");
  }

  @Override
  public synchronized void start() {
    if (isRunning()) {
      return;
    }
    if (server != null) {
      if (!server.isTerminated()) {
        throw new IllegalStateException(
            "The previous Unified Market Data gRPC server has not terminated");
      }
      server = null;
    }
    try {
      server = serverBuilder().addService(service).build().start();
    } catch (IOException failure) {
      throw new IllegalStateException(
          "The Unified Market Data gRPC server failed to start", failure);
    }
  }

  @Override
  public synchronized void stop() {
    final Server stopping = server;
    if (stopping == null) {
      return;
    }
    stopping.shutdownNow();
    try {
      if (!stopping.awaitTermination(SHUTDOWN_SECONDS, TimeUnit.SECONDS)
          || !stopping.isTerminated()) {
        throw new IllegalStateException(
            "The Unified Market Data gRPC server did not terminate before the shutdown deadline");
      }
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(
          "The thread received an interrupt while stopping the Unified Market Data gRPC server",
          interrupted);
    }
    server = null;
  }

  @Override
  public boolean isRunning() {
    final Server current = server;
    return current != null && !current.isShutdown();
  }

  /** Returns the bound public port, including an ephemeral test port, or -1 while stopped. */
  public int boundPort() {
    final Server current = server;
    return current == null ? -1 : current.getPort();
  }

  private ServerBuilder<?> serverBuilder() throws IOException {
    if (!security.tlsEnabled()) {
      return ServerBuilder.forPort(port);
    }
    return NettyServerBuilder.forPort(port)
        .sslContext(
            GrpcSslContexts.forServer(
                    new File(security.certificatePath()), new File(security.privateKeyPath()))
                .trustManager(new File(security.trustCertificatePath()))
                .clientAuth(ClientAuth.REQUIRE)
                .build());
  }
}
