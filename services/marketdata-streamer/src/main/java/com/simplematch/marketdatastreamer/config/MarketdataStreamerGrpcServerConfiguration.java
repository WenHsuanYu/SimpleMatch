package com.simplematch.marketdatastreamer.config;

import com.simplematch.config.GrpcProperties;
import com.simplematch.marketdatastreamer.stream.MarketDataGrpcService;
import io.grpc.BindableService;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth;
import java.io.File;
import java.io.IOException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Configures the market-data stream's gRPC server lifecycle. */
@Configuration(proxyBeanMethods = false)
public class MarketdataStreamerGrpcServerConfiguration {
  /** Starts the public stream server only when the service is enabled. */
  @Bean
  @ConditionalOnProperty(
      name = "simplematch.marketdata-streamer.enabled",
      havingValue = "true",
      matchIfMissing = false)
  SmartLifecycle marketdataStreamerGrpcServer(
      MarketdataStreamerProperties properties,
      GrpcProperties grpcProperties,
      MarketDataGrpcService service) {
    return new SmartLifecycle() {
      private Server server;
      private final AtomicBoolean running = new AtomicBoolean();

      @Override
      public void start() {
        if (running.get()) {
          return;
        }
        try {
          server =
              serverBuilder(properties.grpcPort(), grpcProperties)
                  .addService((BindableService) service)
                  .build()
                  .start();
          running.set(true);
        } catch (IOException failure) {
          throw new IllegalStateException("The Market Data gRPC server failed to start", failure);
        }
      }

      @Override
      public void stop() {
        if (server != null) {
          server.shutdown();
        }
        running.set(false);
      }

      @Override
      public boolean isRunning() {
        return running.get();
      }
    };
  }

  private ServerBuilder<?> serverBuilder(int port, GrpcProperties properties) throws IOException {
    final GrpcProperties.SecurityProperties security = properties.security();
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
