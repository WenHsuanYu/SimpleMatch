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
import java.util.concurrent.atomic.AtomicReference;
import org.springframework.context.SmartLifecycle;

/** Starts and shuts down the Local Unified Market Data gRPC endpoint with the Spring context. */
public final class UnifiedMarketDataGrpcServer implements SmartLifecycle {
  private static final int SHUTDOWN_SECONDS = 5;

  // Lifecycle changes hold the monitor; atomic publication keeps status reads nonblocking.
  private final AtomicReference<Server> server = new AtomicReference<>();
  private final ServerStarter starter;

  @FunctionalInterface
  interface ServerStarter {
    Server start() throws IOException;
  }

  /** Preserves the platform gRPC mTLS policy for the standalone Local service. */
  public UnifiedMarketDataGrpcServer(
      int port, GrpcProperties properties, MarketDataGrpcService service) {
    this(port, properties, service, () -> startServer(port, properties, service));
  }

  UnifiedMarketDataGrpcServer(
      int port, GrpcProperties properties, MarketDataGrpcService service, ServerStarter starter) {
    if (port < 0 || port > 65_535) {
      throw new IllegalArgumentException("Unified Market Data gRPC port is invalid");
    }
    Objects.requireNonNull(properties, "properties");
    Objects.requireNonNull(service, "service");
    this.starter = Objects.requireNonNull(starter, "starter");
  }

  @Override
  public synchronized void start() {
    if (isRunning()) {
      return;
    }
    final Server previous = server.get();
    if (previous != null) {
      if (!previous.isTerminated()) {
        throw new IllegalStateException(
            "The previous Unified Market Data gRPC server has not terminated");
      }
      server.set(null);
    }
    try {
      server.set(Objects.requireNonNull(starter.start(), "started gRPC server"));
    } catch (IOException failure) {
      throw new IllegalStateException(
          "The Unified Market Data gRPC server failed to start", failure);
    }
  }

  @Override
  public synchronized void stop() {
    final Server stopping = server.get();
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
    server.set(null);
  }

  @Override
  public boolean isRunning() {
    final Server current = server.get();
    return current != null && !current.isShutdown();
  }

  /** Returns the bound public port, including an ephemeral test port, or -1 while stopped. */
  public int boundPort() {
    final Server current = server.get();
    return current == null ? -1 : current.getPort();
  }

  private static Server startServer(
      int port, GrpcProperties properties, MarketDataGrpcService service) throws IOException {
    return serverBuilder(port, properties.security()).addService(service).build().start();
  }

  private static ServerBuilder<?> serverBuilder(
      int port, GrpcProperties.SecurityProperties security) throws IOException {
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
