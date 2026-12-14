package com.simplematch.quickfixgateway.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.simplematch.config.GrpcProperties;
import com.simplematch.config.GrpcProperties.GrpcTargetsProperties;
import com.simplematch.contracts.account.v2.AccountLifecycleEvent;
import com.simplematch.contracts.account.v2.AccountLifecycleState;
import com.simplematch.contracts.account.v2.AccountReservationServiceGrpc;
import com.simplematch.contracts.account.v2.ReservationCommand;
import com.simplematch.contracts.orders.v2.NewOrderCommand;
import com.simplematch.contracts.orders.v2.OrderAdmissionAccepted;
import com.simplematch.contracts.risk.v2.OrderAdmissionResponse;
import com.simplematch.contracts.risk.v2.OrderAdmissionServiceGrpc;
import com.simplematch.quickfixgateway.risk.GrpcRiskSubmissionClient;
import com.simplematch.quickfixgateway.risk.RiskSubmissionResult;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;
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
import java.time.Duration;
import java.util.Collection;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;

/** Protects W3C trace propagation across real synchronous gRPC client/server transports. */
class GrpcTracingPropagationTest {
  @Test
  void gatewayRiskAccountSpansShareTraceWithoutAttachingBusinessIdentifiers() throws Exception {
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
          final Server riskServer = ServerBuilder.forPort(0)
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
            final var beans = new DefaultListableBeanFactory();
            beans.registerSingleton("grpcTelemetry", telemetry);
            final var properties = new GrpcProperties(
                new GrpcTargetsProperties("unused", "127.0.0.1:" + riskServer.getPort()));
            final ManagedChannel gatewayChannel = new QuickFixGatewayIntegrationConfiguration()
                .riskServiceChannel(properties, beans.getBeanProvider(GrpcTelemetry.class));
            try {
              final RiskSubmissionResult result = new GrpcRiskSubmissionClient(gatewayChannel, 2000)
                  .submitNewOrder(NewOrderCommand.newBuilder()
                      .setOrderId("PRIVATE-ORDER-ID-NOT-FOR-SPANS").build());
              assertThat(result.outcome()).isEqualTo(RiskSubmissionResult.Outcome.ACCEPTED);

              await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                assertThat(exporter.getFinishedSpanItems()).hasSize(4);
                assertThat(rejectedExports).hasValue(4);
              });
              final var spans = exporter.getFinishedSpanItems();
              assertThat(spans).hasSize(4);
              assertThat(spans.stream().map(span -> span.getSpanContext().getTraceId()).distinct())
                  .hasSize(1);
              assertThat(spans.stream().filter(span -> !span.getParentSpanId()
                  .equals(SpanId.getInvalid())).count()).isEqualTo(3);
              assertThat(spans).noneMatch(span -> span.getAttributes().toString()
                  .contains("PRIVATE-ORDER-ID-NOT-FOR-SPANS"));
              assertThat(spans).allMatch(span -> span.getAttributes()
                  .get(AttributeKey.stringKey("rpc.system")) != null);
              // A failing telemetry exporter must not change the accepted synthetic RPC response.
              assertThat(rejectedExports).hasValue(4);
            } finally {
              gatewayChannel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            }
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
}
