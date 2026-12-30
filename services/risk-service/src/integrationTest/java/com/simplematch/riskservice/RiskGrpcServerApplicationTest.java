package com.simplematch.riskservice;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.proto.v1.account.AccountReservationServiceGrpc;
import com.simplematch.proto.v1.account.ReservationCommand;
import com.simplematch.proto.v1.risk.CloseTradingSessionRequest;
import com.simplematch.proto.v1.risk.GetAdmissionOutcomeRequest;
import com.simplematch.proto.v1.risk.OrderAdmissionServiceGrpc;
import com.simplematch.proto.v1.risk.TradingSessionOperationsServiceGrpc;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.grpc.server.lifecycle.GrpcServerLifecycle;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@SpringBootTest(
    properties = {
      "spring.grpc.server.port=0",
      "simplematch.risk-service.scheduling-enabled=false",
      "simplematch.risk-service.market-reference.publish-open-barriers-on-startup=false",
      "simplematch.risk-service.market-reference.artifact-location="
          + "classpath:/market-reference/market_reference_local.json",
      "simplematch.risk-service.market-reference.trading-day=2026-08-11",
      "simplematch.risk-service.market-reference.matching-image-digest=sha256:"
          + "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
          + "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
      "spring.main.web-application-type=none"
    })
@ActiveProfiles("test")
class RiskGrpcServerApplicationTest {
  @Autowired private GrpcServerLifecycle server;

  @DynamicPropertySource
  static void configureDataSource(DynamicPropertyRegistry registry) {
    registry.add(
        "spring.datasource.url", () -> "jdbc:postgresql://configuration.invalid:5432/risk");
  }

  @Test
  void exposesRiskServicesWithoutAccountServiceOnTheProductionGrpcServer() throws Exception {
    final ManagedChannel channel =
        ManagedChannelBuilder.forAddress("127.0.0.1", server.getPort()).usePlaintext().build();
    try {
      assertThatThrownBy(
              () ->
                  TradingSessionOperationsServiceGrpc.newBlockingStub(channel)
                      .withDeadlineAfter(5, TimeUnit.SECONDS)
                      .closeTradingSession(
                          CloseTradingSessionRequest.newBuilder()
                              .setTradingSessionId("2026-08-12-regular")
                              .build()))
          .isInstanceOf(StatusRuntimeException.class)
          .extracting(failure -> Status.fromThrowable(failure).getCode())
          .isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThatThrownBy(() -> OrderAdmissionServiceGrpc.newBlockingStub(channel)
          .withDeadlineAfter(5, TimeUnit.SECONDS)
          .getAdmissionOutcome(GetAdmissionOutcomeRequest.getDefaultInstance()))
          .isInstanceOf(StatusRuntimeException.class)
          .extracting(failure -> Status.fromThrowable(failure).getCode())
          .isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThatThrownBy(() -> AccountReservationServiceGrpc.newBlockingStub(channel)
          .withDeadlineAfter(5, TimeUnit.SECONDS)
          .reserve(ReservationCommand.getDefaultInstance()))
          .isInstanceOf(StatusRuntimeException.class)
          .extracting(failure -> Status.fromThrowable(failure).getCode())
          .isEqualTo(Status.Code.UNIMPLEMENTED);
    } finally {
      channel.shutdownNow();
      channel.awaitTermination(5, TimeUnit.SECONDS);
    }
  }
}
