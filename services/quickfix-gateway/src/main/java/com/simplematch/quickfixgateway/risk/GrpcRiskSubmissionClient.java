package com.simplematch.quickfixgateway.risk;

import com.simplematch.contracts.v2.VenueMic;
import com.simplematch.proto.v1.risk.CancelOrderCommand;
import com.simplematch.proto.v1.risk.NewOrderCommand;
import com.simplematch.proto.v1.risk.OrderAdmissionResponse;
import com.simplematch.proto.v1.risk.OrderAdmissionServiceGrpc;
import com.simplematch.quickfixgateway.wal.WalRecord;
import io.grpc.Channel;
import java.time.LocalDate;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/** Submits durable Gateway commands through Risk's production v2 durable-admission contract. */
public final class GrpcRiskSubmissionClient implements RiskSubmissionClient {
  /** Stable gRPC service name used when configuring channel retry policy for Risk admission. */
  public static final String ADMISSION_SERVICE_NAME = OrderAdmissionServiceGrpc.SERVICE_NAME;

  private final OrderAdmissionServiceGrpc.OrderAdmissionServiceBlockingStub blockingStub;
  private final long deadlineMillis;
  private final RiskCommandMapper commandMapper;

  /** Creates a v2 admission client for the shared Risk channel and ingress venue identity. */
  public GrpcRiskSubmissionClient(
      Channel channel,
      long deadlineMillis,
      VenueMic ingressVenue,
      LocalDate tradingDay) {
    blockingStub = OrderAdmissionServiceGrpc.newBlockingStub(channel);
    this.deadlineMillis = deadlineMillis;
    this.commandMapper = new RiskCommandMapper(
        Objects.requireNonNull(ingressVenue, "ingressVenue"),
        Objects.requireNonNull(tradingDay, "tradingDay"));
  }

  @Override
  public RiskSubmissionResult submitNewOrder(WalRecord command) {
    final NewOrderCommand mapped = commandMapper.toNewOrder(command);
    final OrderAdmissionResponse response =
        blockingStub
            .withDeadlineAfter(deadlineMillis, TimeUnit.MILLISECONDS)
            .submitNewOrder(mapped);
    return toResult(response, mapped.getOrderId());
  }

  @Override
  public RiskSubmissionResult submitCancel(WalRecord command, String targetOrderId) {
    final CancelOrderCommand mapped = commandMapper.toCancelOrder(command, targetOrderId);
    final OrderAdmissionResponse response =
        blockingStub
            .withDeadlineAfter(deadlineMillis, TimeUnit.MILLISECONDS)
            .submitCancel(mapped);
    return toResult(response, mapped.getOrderId());
  }

  private RiskSubmissionResult toResult(OrderAdmissionResponse response, String orderId) {
    if (response.hasAccepted()) {
      return new RiskSubmissionResult(
          orderId, RiskSubmissionResult.Outcome.ACCEPTED, "", "");
    }
    if (response.hasRejected()) {
      final var rejected = response.getRejected();
      return new RiskSubmissionResult(
          orderId,
          RiskSubmissionResult.Outcome.REJECTED,
          rejected.getReason().name(),
          rejected.getReasonDetail());
    }
    throw new IllegalStateException("risk-service returned no v2 admission outcome");
  }
}
