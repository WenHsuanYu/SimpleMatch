package com.simplematch.accountservice.grpc;

import com.simplematch.accountservice.bootstrap.AccountServiceRuntime;
import com.simplematch.config.GrpcProperties;
import io.grpc.BindableService;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.instrumentation.grpc.v1_6.GrpcTelemetry;
import java.io.File;
import java.io.IOException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Configures the account-service gRPC server lifecycle. */
@Configuration
public class GrpcServerConfiguration {
  @Bean
  @ConditionalOnProperty(
      name = "simplematch.account-service.grpc.enabled",
      havingValue = "true",
      matchIfMissing = true)
  SmartLifecycle grpcServerLifecycle(
      AccountServiceRuntime runtime,
      GrpcProperties grpcProperties,
      AccountReservationV2GrpcService v2Service,
      ObjectProvider<GrpcTelemetry> tracing) {
    return new SmartLifecycle() {
      private Server server;
      private final AtomicBoolean running = new AtomicBoolean();

      @Override
      public void start() {
        if (running.get()) {
          return;
        }
        try {
          final ServerBuilder<?> builder = serverBuilder(runtime.grpcPort(), grpcProperties);
          tracing.ifAvailable(telemetry -> builder.intercept(telemetry.createServerInterceptor()));
          server =
              builder
                  .addService((BindableService) v2Service)
                  .build()
                  .start();
          running.set(true);
        } catch (IOException e) {
          throw new IllegalStateException("The Account gRPC server could not start.", e);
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

  @Bean
  @ConditionalOnProperty(name = "simplematch.otel.grpc.enabled", havingValue = "true")
  GrpcTelemetry accountGrpcTelemetry(OpenTelemetry openTelemetry) {
    return GrpcTelemetry.create(openTelemetry);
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
