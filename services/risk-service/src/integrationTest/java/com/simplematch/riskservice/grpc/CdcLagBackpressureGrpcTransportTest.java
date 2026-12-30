package com.simplematch.riskservice.grpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.simplematch.proto.v1.risk.CancelOrderCommand;
import com.simplematch.proto.v1.risk.NewOrderCommand;
import com.simplematch.proto.v1.risk.OrderAdmissionResponse;
import com.simplematch.proto.v1.risk.OrderAdmissionServiceGrpc;
import com.simplematch.riskservice.admission.AdmissionCommand;
import com.simplematch.riskservice.admission.CdcLagBackpressurePolicy;
import com.simplematch.riskservice.admission.CdcLagSnapshot;
import com.simplematch.riskservice.admission.OrderAdmissionService;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;

class CdcLagBackpressureGrpcTransportTest {
  private static final Instant NOW = Instant.parse("2026-07-28T10:00:00Z");
  private static final Clock CLOCK = Clock.fixed(NOW, ZoneOffset.UTC);

  @Test
  void excessiveCdcLagIsResourceExhaustedAcrossBothGrpcMethods() throws Exception {
    assertWireBackpressure(
        new CdcLagSnapshot(11, NOW),
        Status.Code.RESOURCE_EXHAUSTED,
        "admission capacity is temporarily limited");
  }

  @Test
  void staleCdcMetricIsUnavailableAcrossBothGrpcMethods() throws Exception {
    assertWireBackpressure(
        new CdcLagSnapshot(0, NOW.minusSeconds(31)),
        Status.Code.UNAVAILABLE,
        "admission availability cannot be determined");
  }

  private static void assertWireBackpressure(
      CdcLagSnapshot snapshot, Status.Code expectedCode, String expectedDescription)
      throws IOException, InterruptedException {
    final CdcLagBackpressurePolicy policy =
        new CdcLagBackpressurePolicy(
            ignored -> snapshot,
            new CdcLagBackpressurePolicy.Threshold(
                "matching.commands", 10, Duration.ofSeconds(30)),
            CLOCK);
    final OrderAdmissionService admissions =
        mock(OrderAdmissionService.class);
    final GrpcAdmissionCommandValidator validator = mock(GrpcAdmissionCommandValidator.class);
    final AdmissionCommand validated = mock(AdmissionCommand.class);
    when(validator.validate(any(NewOrderCommand.class))).thenReturn(validated);
    when(validator.validateCancel(any(CancelOrderCommand.class))).thenReturn(validated);
    when(admissions.admitNewOrder(any(AdmissionCommand.class)))
        .thenAnswer(
            invocation -> {
              policy.check();
              return null;
            });
    when(admissions.admitCancelOrder(any(AdmissionCommand.class)))
        .thenAnswer(
            invocation -> {
              policy.check();
              return null;
            });

    final Server server =
        ServerBuilder.forPort(0)
            .addService(new GrpcOrderAdmissionService(admissions, validator, CLOCK))
            .build()
            .start();
    final ManagedChannel channel =
        ManagedChannelBuilder.forAddress("127.0.0.1", server.getPort()).usePlaintext().build();
    try {
      final OrderAdmissionServiceGrpc.OrderAdmissionServiceStub stub =
          OrderAdmissionServiceGrpc.newStub(channel);
      assertWireError(
          observer -> stub.submitNewOrder(NewOrderCommand.getDefaultInstance(), observer),
          expectedCode,
          expectedDescription);
      assertWireError(
          observer -> stub.submitCancel(CancelOrderCommand.getDefaultInstance(), observer),
          expectedCode,
          expectedDescription);
    } finally {
      channel.shutdownNow();
      server.shutdownNow();
      channel.awaitTermination(5, TimeUnit.SECONDS);
      server.awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  private static void assertWireError(
      Consumer<StreamObserver<OrderAdmissionResponse>> call,
      Status.Code expectedCode,
      String expectedDescription)
      throws InterruptedException {
    final CountDownLatch terminal = new CountDownLatch(1);
    final AtomicReference<OrderAdmissionResponse> payload = new AtomicReference<>();
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final AtomicBoolean completed = new AtomicBoolean();
    call.accept(
        new StreamObserver<>() {
          @Override
          public void onNext(OrderAdmissionResponse response) {
            payload.set(response);
          }

          @Override
          public void onError(Throwable error) {
            failure.set(error);
            terminal.countDown();
          }

          @Override
          public void onCompleted() {
            completed.set(true);
            terminal.countDown();
          }
        });

    assertThat(terminal.await(5, TimeUnit.SECONDS)).isTrue();
    assertThat(payload.get()).isNull();
    assertThat(completed.get()).isFalse();
    assertThat(failure.get()).isInstanceOf(StatusRuntimeException.class);
    final Status status = Status.fromThrowable(failure.get());
    assertThat(status.getCode()).isEqualTo(expectedCode);
    assertThat(status.getDescription()).isEqualTo(expectedDescription);
  }
}
