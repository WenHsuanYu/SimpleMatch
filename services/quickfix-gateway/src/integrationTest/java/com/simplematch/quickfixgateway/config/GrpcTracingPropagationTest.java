package com.simplematch.quickfixgateway.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;

import com.simplematch.proto.v1.account.AccountLifecycleEvent;
import com.simplematch.proto.v1.account.AccountLifecycleState;
import com.simplematch.proto.v1.account.AccountReservationServiceGrpc;
import com.simplematch.proto.v1.account.ReservationCommand;
import com.simplematch.proto.v1.risk.NewOrderCommand;
import com.simplematch.proto.v1.risk.OrderAdmissionAccepted;
import com.simplematch.proto.v1.risk.OrderAdmissionResponse;
import com.simplematch.proto.v1.risk.OrderAdmissionServiceGrpc;
import com.simplematch.quickfixgateway.domain.OrderSide;
import com.simplematch.quickfixgateway.domain.OrderType;
import com.simplematch.quickfixgateway.domain.TimeInForce;
import com.simplematch.quickfixgateway.fix.OrderSessionRegistry;
import com.simplematch.quickfixgateway.risk.RiskSubmissionClient;
import com.simplematch.quickfixgateway.risk.RiskSubmissionResult;
import com.simplematch.quickfixgateway.wal.DurableIntentStore;
import com.simplematch.quickfixgateway.wal.FixSessionIdentity;
import com.simplematch.quickfixgateway.wal.WalCommand;
import com.simplematch.quickfixgateway.wal.WalMetadata;
import com.simplematch.quickfixgateway.wal.WalOrderReference;
import com.simplematch.quickfixgateway.wal.WalOrderTerms;
import com.simplematch.quickfixgateway.wal.WalRecord;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import io.netty.handler.ssl.ClientAuth;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.SpanId;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.propagation.ContextPropagators;
import io.opentelemetry.instrumentation.grpc.v1_6.GrpcTelemetry;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import io.opentelemetry.sdk.trace.export.SpanExporter;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Collection;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.ssl.SslAutoConfiguration;
import org.springframework.boot.grpc.client.autoconfigure.CompositeChannelFactoryAutoConfiguration;
import org.springframework.boot.grpc.client.autoconfigure.GrpcClientAutoConfiguration;
import org.springframework.boot.grpc.client.autoconfigure.GrpcClientObservationAutoConfiguration;
import org.springframework.boot.micrometer.observation.autoconfigure.ObservationAutoConfiguration;
import org.springframework.boot.micrometer.tracing.autoconfigure.MicrometerTracingAutoConfiguration;
import org.springframework.boot.micrometer.tracing.opentelemetry.autoconfigure.OpenTelemetryTracingAutoConfiguration;
import org.springframework.boot.opentelemetry.autoconfigure.OpenTelemetrySdkAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

/** Protects W3C trace propagation across real synchronous gRPC client/server transports. */
class GrpcTracingPropagationTest {
  @Test
  void gatewayRiskAccountSpansShareTraceWithoutAttachingBusinessIdentifiers(
      @TempDir Path certificates) throws Exception {
    identity(certificates, "server", "serverAuth");
    identity(certificates, "client", "clientAuth");
    final var exporter = InMemorySpanExporter.create();
    final var rejectedExports = new AtomicInteger();
    final SpanExporter unavailable = new SpanExporter() {
      @Override
      public CompletableResultCode export(Collection<SpanData> spans) {
        rejectedExports.incrementAndGet();
        return CompletableResultCode.ofFailure();
      }

      @Override
      public CompletableResultCode flush() {
        return CompletableResultCode.ofSuccess();
      }

      @Override
      public CompletableResultCode shutdown() {
        return CompletableResultCode.ofSuccess();
      }
    };
    try (var provider = SdkTracerProvider.builder()
        .addSpanProcessor(SimpleSpanProcessor.create(exporter))
        .addSpanProcessor(SimpleSpanProcessor.create(unavailable)).build()) {
      final var openTelemetry = OpenTelemetrySdk.builder()
          .setTracerProvider(provider)
          .setPropagators(ContextPropagators.create(W3CTraceContextPropagator.getInstance()))
          .build();
      final GrpcTelemetry telemetry = GrpcTelemetry.create(openTelemetry);
      final Server accountServer = ServerBuilder.forPort(0)
          .intercept(telemetry.createServerInterceptor())
          .addService(new AccountReservationServiceGrpc.AccountReservationServiceImplBase() {
            @Override
            public void reserve(ReservationCommand command,
                StreamObserver<AccountLifecycleEvent> responseObserver) {
              responseObserver.onNext(AccountLifecycleEvent.newBuilder()
                  .setState(AccountLifecycleState.ACCOUNT_LIFECYCLE_STATE_RESERVED).build());
              responseObserver.onCompleted();
            }
          }).build();
      try {
        accountServer.start();
        final ManagedChannel riskAccountChannel = ManagedChannelBuilder
            .forAddress("127.0.0.1", accountServer.getPort()).usePlaintext()
            .intercept(telemetry.createClientInterceptor()).build();
        try {
          final Server riskServer = NettyServerBuilder.forPort(0)
              .sslContext(GrpcSslContexts.forServer(
                      certificates.resolve("server.crt").toFile(),
                      certificates.resolve("server.key").toFile())
                  .trustManager(certificates.resolve("client.crt").toFile())
                  .clientAuth(ClientAuth.REQUIRE).build())
              .intercept(telemetry.createServerInterceptor())
              .addService(new OrderAdmissionServiceGrpc.OrderAdmissionServiceImplBase() {
                @Override
                public void submitNewOrder(NewOrderCommand command,
                    StreamObserver<OrderAdmissionResponse> responseObserver) {
                  AccountReservationServiceGrpc.newBlockingStub(riskAccountChannel)
                      .withDeadlineAfter(2, TimeUnit.SECONDS)
                      .reserve(ReservationCommand.newBuilder().build());
                  responseObserver.onNext(OrderAdmissionResponse.newBuilder()
                      .setAccepted(OrderAdmissionAccepted.newBuilder().build()).build());
                  responseObserver.onCompleted();
                }
              }).build();
          try {
            riskServer.start();
            new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                    SslAutoConfiguration.class, GrpcClientAutoConfiguration.class,
                    CompositeChannelFactoryAutoConfiguration.class,
                    ObservationAutoConfiguration.class,
                    MicrometerTracingAutoConfiguration.class,
                    OpenTelemetrySdkAutoConfiguration.class,
                    OpenTelemetryTracingAutoConfiguration.class,
                    GrpcClientObservationAutoConfiguration.class))
                .withUserConfiguration(GatewayIntegrationConfiguration.class)
                .withPropertyValues(
                    "spring.grpc.client.channel.risk.target=dns:///localhost:"
                        + riskServer.getPort(),
                    "spring.grpc.client.channel.risk.ssl.enabled=true",
                    "spring.grpc.client.channel.risk.ssl.bundle=grpc",
                    "spring.ssl.bundle.pem.grpc.keystore.certificate="
                        + certificates.resolve("client.crt").toUri(),
                    "spring.ssl.bundle.pem.grpc.keystore.private-key="
                        + certificates.resolve("client.key").toUri(),
                    "spring.ssl.bundle.pem.grpc.truststore.certificate="
                        + certificates.resolve("server.crt").toUri(),
                    "spring.grpc.client.observation.enabled=true",
                    "management.opentelemetry.enabled=true",
                    "management.tracing.export.enabled=true",
                    "management.tracing.export.otlp.enabled=false",
                    "management.tracing.sampling.probability=1.0")
                .withBean(OpenTelemetry.class, () -> openTelemetry)
                .withBean(GatewayIngressProperties.class,
                    () -> new GatewayIngressProperties("XTAI", LocalDate.of(2026, 8, 11)))
                .withBean(GatewayRiskClientProperties.class,
                    () -> new GatewayRiskClientProperties(2000))
                .withBean(DurableIntentStore.class, () -> mock(DurableIntentStore.class))

                .withBean(OrderSessionRegistry.class, OrderSessionRegistry::new)
                .run(context -> {
                  assertThat(context).hasNotFailed();
                  final RiskSubmissionResult result = context.getBean(RiskSubmissionClient.class)
                      .submitNewOrder(new WalRecord(
                          new WalMetadata(
                              "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c11",
                              Instant.parse("2026-08-11T01:00:00Z").toEpochMilli(),
                              "quickfix-gateway"),
                          new FixSessionIdentity("T123401", "XTAI", "FIX.4.4:XTAI->T123401"),
                          new WalOrderReference(
                              "PRIVATE-ORDER-ID-NOT-FOR-SPANS",
                              "C1",
                              "",
                              "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c13",
                              "1234"),
                          new WalCommand.NewOrder(new WalOrderTerms(
                              "2330",
                              OrderSide.BUY,
                              "10",
                              "100",
                              OrderType.LIMIT,
                              TimeInForce.ROD))));
                  assertThat(result.outcome()).isEqualTo(RiskSubmissionResult.Outcome.ACCEPTED);

                  await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                    assertThat(exporter.getFinishedSpanItems()).hasSize(4);
                    assertThat(rejectedExports).hasValue(4);
                  });
                  final var spans = exporter.getFinishedSpanItems();
                  assertThat(spans.stream()
                      .map(span -> span.getSpanContext().getTraceId()).distinct())
                      .hasSize(1);
                  assertThat(spans.stream().filter(span -> !span.getParentSpanId()
                      .equals(SpanId.getInvalid())).count()).isEqualTo(3);
                  assertThat(spans).noneMatch(span -> span.getAttributes().toString()
                      .contains("PRIVATE-ORDER-ID-NOT-FOR-SPANS"));
                  assertThat(spans).allMatch(span ->
                      span.getAttributes().get(AttributeKey.stringKey("rpc.service")) != null
                          && span.getAttributes()
                              .get(AttributeKey.stringKey("rpc.method")) != null);
                });
          } finally {
            riskServer.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
          }
        } finally {
          riskAccountChannel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
      } finally {
        accountServer.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
      }
    }
  }

  private static void identity(Path certificates, String name, String usage)
      throws IOException, InterruptedException {
    final var process = new ProcessBuilder(
        "openssl", "req", "-x509", "-newkey", "rsa:2048", "-noenc", "-days", "1",
        "-keyout", certificates.resolve(name + ".key").toString(),
        "-out", certificates.resolve(name + ".crt").toString(),
        "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1",
        "-addext", "extendedKeyUsage=" + usage)
        .redirectOutput(ProcessBuilder.Redirect.DISCARD)
        .redirectError(ProcessBuilder.Redirect.DISCARD).start();
    try {
      assertThat(process.waitFor(15, TimeUnit.SECONDS)).isTrue();
      assertThat(process.exitValue()).isZero();
    } finally {
      if (process.isAlive()) {
        process.destroyForcibly();
      }
    }
  }
}
