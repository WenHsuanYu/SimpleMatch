package com.simplematch.quickfixgateway.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

import com.simplematch.proto.v1.risk.CancelOrderCommand;
import com.simplematch.proto.v1.risk.CloseTradingSessionRequest;
import com.simplematch.proto.v1.risk.CloseTradingSessionResponse;
import com.simplematch.proto.v1.risk.GetAdmissionOutcomeRequest;
import com.simplematch.proto.v1.risk.GetAdmissionOutcomeResponse;
import com.simplematch.proto.v1.risk.NewOrderCommand;
import com.simplematch.proto.v1.risk.OrderAdmissionAccepted;
import com.simplematch.proto.v1.risk.OrderAdmissionResponse;
import com.simplematch.proto.v1.risk.OrderAdmissionServiceGrpc;
import com.simplematch.proto.v1.risk.TradingSessionOperationsServiceGrpc;
import com.simplematch.quickfixgateway.domain.OrderSide;
import com.simplematch.quickfixgateway.domain.OrderType;
import com.simplematch.quickfixgateway.domain.TimeInForce;
import com.simplematch.quickfixgateway.fix.OrderSessionRegistry;
import com.simplematch.quickfixgateway.operations.RetryableTradingSessionCloseException;
import com.simplematch.quickfixgateway.operations.TradingSessionClosePort;
import com.simplematch.quickfixgateway.risk.RiskReconciliationClient;
import com.simplematch.quickfixgateway.risk.RiskSubmissionClient;
import com.simplematch.quickfixgateway.wal.DurableIntentStore;
import com.simplematch.quickfixgateway.wal.FixSessionIdentity;
import com.simplematch.quickfixgateway.wal.WalCommand;
import com.simplematch.quickfixgateway.wal.WalMetadata;
import com.simplematch.quickfixgateway.wal.WalOrderReference;
import com.simplematch.quickfixgateway.wal.WalOrderTerms;
import com.simplematch.quickfixgateway.wal.WalRecord;
import io.grpc.Context;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.time.Instant;
import java.time.LocalDate;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.ssl.SslAutoConfiguration;
import org.springframework.boot.grpc.client.autoconfigure.CompositeChannelFactoryAutoConfiguration;
import org.springframework.boot.grpc.client.autoconfigure.GrpcClientAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

/** Qualifies the production Risk channel policy at its real RPC boundary. */
class GrpcRiskResilienceIntegrationTest {
  private static final OrderAdmissionResponse ACCEPTED = OrderAdmissionResponse.newBuilder()
      .setAccepted(OrderAdmissionAccepted.getDefaultInstance()).build();

  @Test
  void retriesOnlyStableSubmissionsAndDoesNotAmplifyOverload() throws Exception {
    final var orders = new CopyOnWriteArrayList<NewOrderCommand>();
    final var cancels = new CopyOnWriteArrayList<CancelOrderCommand>();
    final var lookups = new AtomicInteger();
    final var closes = new AtomicInteger();
    final var server = ServerBuilder.forPort(0)
        .addService(new OrderAdmissionServiceGrpc.OrderAdmissionServiceImplBase() {
          @Override
          public void submitNewOrder(NewOrderCommand command,
              StreamObserver<OrderAdmissionResponse> observer) {
            orders.add(command);
            final long attempts = orders.stream().filter(command::equals).count();
            switch (command.getCommandId()) {
              case String id when id.equals(commandId("overload")) ->
                  observer.onError(Status.RESOURCE_EXHAUSTED.asRuntimeException());
              case String id when id.equals(commandId("unavailable")) ->
                  observer.onError(Status.UNAVAILABLE.asRuntimeException());
              case String id when id.equals(commandId("invalid")) ->
                  observer.onError(Status.INVALID_ARGUMENT.asRuntimeException());
              case String id when id.equals(commandId("committed-headers")) -> {
                observer.onNext(ACCEPTED);
                observer.onError(Status.UNAVAILABLE.asRuntimeException());
              }
              default -> replyAfterTransientFailure(attempts, observer);
            }
          }

          @Override
          public void submitCancel(CancelOrderCommand command,
              StreamObserver<OrderAdmissionResponse> observer) {
            cancels.add(command);
            replyAfterTransientFailure(cancels.size(), observer);
          }

          @Override
          public void getAdmissionOutcome(GetAdmissionOutcomeRequest request,
              StreamObserver<GetAdmissionOutcomeResponse> observer) {
            lookups.incrementAndGet();
            observer.onError(Status.UNAVAILABLE.asRuntimeException());
          }
        })
        .addService(
            new TradingSessionOperationsServiceGrpc.TradingSessionOperationsServiceImplBase() {
              @Override
              public void closeTradingSession(CloseTradingSessionRequest request,
                  StreamObserver<CloseTradingSessionResponse> observer) {
                closes.incrementAndGet();
                observer.onError(Status.UNAVAILABLE.asRuntimeException());
              }
            }).build().start();
    try {
      context(server.getPort(), 1500).run(context -> {
        assertThat(context).hasNotFailed();
        final var risk = context.getBean(RiskSubmissionClient.class);
        final var order = order("stable");
        assertThat(risk.submitNewOrder(order).accepted()).isTrue();
        assertThat(orders).extracting(NewOrderCommand::getCommandId)
            .containsExactly(commandId("stable"), commandId("stable"));
        final var cancel = cancel("stable-cancel");
        assertThat(risk.submitCancel(cancel, "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c99").accepted())
            .isTrue();
        assertThat(cancels).extracting(CancelOrderCommand::getCommandId)
            .containsExactly(commandId("stable-cancel"), commandId("stable-cancel"));

        assertFailure(() -> risk.submitNewOrder(order("overload")), Status.Code.RESOURCE_EXHAUSTED);
        assertThat(orders).extracting(NewOrderCommand::getCommandId)
            .containsExactly(commandId("stable"), commandId("stable"), commandId("overload"));
        assertFailure(() -> risk.submitNewOrder(order("invalid")), Status.Code.INVALID_ARGUMENT);
        assertFailure(() -> risk.submitNewOrder(order("unavailable")), Status.Code.UNAVAILABLE);
        assertFailure(() -> risk.submitNewOrder(order("committed-headers")),
            Status.Code.UNAVAILABLE);
        assertThat(orders).extracting(NewOrderCommand::getCommandId)
            .containsExactly(commandId("stable"), commandId("stable"), commandId("overload"),
                commandId("invalid"), commandId("unavailable"), commandId("unavailable"),
                commandId("committed-headers"));
        assertFailure(() -> context.getBean(RiskReconciliationClient.class).lookupOutcome("stable"),
            Status.Code.UNAVAILABLE);
        assertThatThrownBy(() -> context.getBean(TradingSessionClosePort.class).close("session"))
            .isInstanceOf(RetryableTradingSessionCloseException.class);
        assertThat(lookups).hasValue(1);
        assertThat(closes).hasValue(1);
        assertThat(risk.submitNewOrder(order("recovered")).accepted()).isTrue();
      });
    } finally {
      assertThat(server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS)).isTrue();
    }
  }

  @Test
  void retrySharesOriginalLogicalDeadline() throws Exception {
    final var remainingMillis = new CopyOnWriteArrayList<Long>();
    final var server = ServerBuilder.forPort(0)
        .addService(new OrderAdmissionServiceGrpc.OrderAdmissionServiceImplBase() {
          @Override
          public void submitNewOrder(NewOrderCommand command,
              StreamObserver<OrderAdmissionResponse> observer) {
            if (commandId("warmup").equals(command.getCommandId())) {
              replyAfterTransientFailure(2, observer);
              return;
            }
            remainingMillis.add(Context.current().getDeadline()
                .timeRemaining(TimeUnit.MILLISECONDS));
            if (remainingMillis.size() == 1) {
              try {
                Thread.sleep(250);
              } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                observer.onError(Status.CANCELLED.asRuntimeException());
                return;
              }
              observer.onError(Status.UNAVAILABLE.asRuntimeException());
            }
            // The second call never produces a terminal response.
          }
        }).build().start();
    try {
      context(server.getPort(), 1000).run(context -> {
        assertThat(context).hasNotFailed();
        final var risk = context.getBean(RiskSubmissionClient.class);
        assertThat(risk.submitNewOrder(order("warmup")).accepted()).isTrue();
        assertFailure(() -> risk.submitNewOrder(order("uncertain")), Status.Code.DEADLINE_EXCEEDED);
        assertThat(remainingMillis).hasSize(2);
        assertThat(remainingMillis.get(1)).isLessThan(remainingMillis.getFirst() - 200);
      });
    } finally {
      assertThat(server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS)).isTrue();
    }
  }

  private static void assertFailure(Runnable call, Status.Code code) {
    assertThatThrownBy(call::run).isInstanceOf(RuntimeException.class)
        .satisfies(failure -> assertThat(Status.fromThrowable(failure).getCode()).isEqualTo(code));
  }

  private static String commandId(String label) {
    return switch (label) {
      case "stable" -> "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c01";
      case "stable-cancel" -> "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c02";
      case "overload" -> "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c03";
      case "invalid" -> "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c04";
      case "unavailable" -> "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c05";
      case "committed-headers" -> "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c06";
      case "recovered" -> "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c07";
      case "warmup" -> "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c08";
      case "uncertain" -> "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c09";
      default -> throw new IllegalArgumentException("Unknown test command label: " + label);
    };
  }

  private static WalRecord order(String label) {
    return new WalRecord(
        new WalMetadata(commandId(label), Instant.parse("2026-08-11T01:00:00Z").toEpochMilli(),
            "quickfix-gateway"),
        new FixSessionIdentity("T123401", "XTAI", "FIX.4.4:XTAI->T123401"),
        new WalOrderReference("O-C1", "C1", "", "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c13", "1234"),
        new WalCommand.NewOrder(new WalOrderTerms(
            "2330", OrderSide.BUY, "10", "100",
            OrderType.LIMIT, TimeInForce.ROD)));
  }

  private static WalRecord cancel(String label) {
    return new WalRecord(
        new WalMetadata(commandId(label), Instant.parse("2026-08-11T01:00:00Z").toEpochMilli(),
            "quickfix-gateway"),
        new FixSessionIdentity("T123401", "XTAI", "FIX.4.4:XTAI->T123401"),
        new WalOrderReference("O-C1", "CXL-1", "C1", "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c13", "1234"),
        new WalCommand.Cancel("2330", OrderSide.BUY));
  }

  private static void replyAfterTransientFailure(
      long attempts, StreamObserver<OrderAdmissionResponse> observer) {
    if (attempts == 1) {
      observer.onError(Status.UNAVAILABLE.asRuntimeException());
    } else {
      observer.onNext(ACCEPTED);
      observer.onCompleted();
    }
  }

  private static ApplicationContextRunner context(int port, int deadlineMillis) {
    return new ApplicationContextRunner()
        .withConfiguration(AutoConfigurations.of(
            SslAutoConfiguration.class, GrpcClientAutoConfiguration.class,
            CompositeChannelFactoryAutoConfiguration.class))
        .withUserConfiguration(GatewayIntegrationConfiguration.class)
        .withPropertyValues("spring.grpc.client.channel.risk.target=dns:///127.0.0.1:" + port)
        .withBean(GatewayIngressProperties.class,
            () -> new GatewayIngressProperties("XTAI", LocalDate.of(2026, 8, 11)))
        .withBean(GatewayRiskClientProperties.class,
            () -> new GatewayRiskClientProperties(deadlineMillis))
        .withBean(DurableIntentStore.class, () -> mock(DurableIntentStore.class))
        .withBean(OrderSessionRegistry.class, OrderSessionRegistry::new);
  }
}
