package com.simplematch.tools.riskmatchinge2e;

import com.simplematch.contracts.orders.v2.NewOrderCommand;
import com.simplematch.contracts.risk.v2.GetAdmissionOutcomeRequest;
import com.simplematch.contracts.risk.v2.GetAdmissionOutcomeResponse;
import com.simplematch.contracts.risk.v2.OrderAdmissionResponse;
import com.simplematch.contracts.risk.v2.OrderAdmissionServiceGrpc;
import com.simplematch.tools.riskmatchinge2e.RiskAdmissionSemantics.ReconciliationState;
import com.simplematch.tools.riskmatchinge2e.RiskMatchingScenario.Scenario;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

/** Observes Risk submission and durable reconciliation without owning saga recovery. */
final class RiskAdmissionProbe {
  private static final Duration LOOKUP_ATTEMPT_TIMEOUT = Duration.ofSeconds(2);
  private static final Duration POLL_INTERVAL = Duration.ofMillis(500);

  private final RiskGateway gateway;
  private final Sleeper sleeper;

  RiskAdmissionProbe(ManagedChannel channel) {
    this(new GrpcRiskGateway(channel), RiskAdmissionProbe::sleepThread);
  }

  RiskAdmissionProbe(RiskGateway gateway, Sleeper sleeper) {
    this.gateway = Objects.requireNonNull(gateway, "risk gateway is required");
    this.sleeper = Objects.requireNonNull(sleeper, "sleeper is required");
  }

  SubmissionObservation submit(Scenario scenario, VerificationDeadline deadline) {
    Objects.requireNonNull(scenario, "scenario is required");
    Objects.requireNonNull(deadline, "deadline is required");
    final Duration remaining =
        deadline.requireRemaining(
            VerificationFailure.Stage.ADMISSION_SUBMISSION,
            VerificationFailure.Code.ADMISSION_SUBMISSION_FAILED,
            "verifier deadline expired before Risk submission");
    try {
      final OrderAdmissionResponse response = gateway.submit(scenario.request(), remaining);
      return new SubmissionObservation(Status.Code.OK, Optional.of(response));
    } catch (StatusRuntimeException failure) {
      if (Status.fromThrowable(failure).getCode() == Status.Code.UNAVAILABLE) {
        return new SubmissionObservation(Status.Code.UNAVAILABLE, Optional.empty());
      }
      throw new VerificationFailure(
          VerificationFailure.Stage.ADMISSION_SUBMISSION,
          VerificationFailure.Code.ADMISSION_SUBMISSION_FAILED,
          "Risk submission failed with gRPC status " + Status.fromThrowable(failure).getCode(),
          failure);
    }
  }

  void awaitAccepted(
      Scenario scenario,
      SubmissionObservation submission,
      VerificationDeadline deadline) {
    Objects.requireNonNull(scenario, "scenario is required");
    Objects.requireNonNull(submission, "submission observation is required");
    Objects.requireNonNull(deadline, "deadline is required");

    if (submission.grpcCode() == Status.Code.OK) {
      synchronousOutcome(scenario, submission);
      return;
    }
    if (submission.grpcCode() != Status.Code.UNAVAILABLE) {
      throw new VerificationFailure(
          VerificationFailure.Stage.ADMISSION_SUBMISSION,
          VerificationFailure.Code.ADMISSION_SUBMISSION_FAILED,
          "unsupported Risk submission status " + submission.grpcCode());
    }
    reconcile(scenario, deadline);
  }

  private void synchronousOutcome(
      Scenario scenario, SubmissionObservation submission) {
    final OrderAdmissionResponse response =
        submission.response().orElseThrow(
            () ->
                new VerificationFailure(
                    VerificationFailure.Stage.ADMISSION_SUBMISSION,
                    VerificationFailure.Code.ADMISSION_SUBMISSION_FAILED,
                    "Risk returned OK without an admission response"));
    if (response.hasRejected()) {
      throw RiskAdmissionSemantics.rejected(
          VerificationFailure.Stage.ADMISSION_SUBMISSION,
          response.getRejected().getReason().name(),
          response.getRejected().getReasonDetail());
    }
    if (!response.hasAccepted()) {
      throw new VerificationFailure(
          VerificationFailure.Stage.ADMISSION_SUBMISSION,
          VerificationFailure.Code.ADMISSION_SUBMISSION_FAILED,
          "Risk returned OK without an accepted or rejected admission outcome");
    }
    RiskAdmissionSemantics.validateSynchronousAccepted(scenario, response);
  }

  private void reconcile(Scenario scenario, VerificationDeadline deadline) {
    while (true) {
      final Optional<GetAdmissionOutcomeResponse> response =
          lookupOutcome(scenario, deadline);
      if (response.isPresent()) {
        final ReconciliationState state =
            RiskAdmissionSemantics.classifyReconciliation(scenario, response.orElseThrow());
        if (state == ReconciliationState.ACCEPTED) {
          return;
        }
        waitForNextLookup(deadline);
      }
    }
  }

  private Optional<GetAdmissionOutcomeResponse> lookupOutcome(
      Scenario scenario, VerificationDeadline deadline) {
    final Duration remaining =
        deadline.requireRemaining(
            VerificationFailure.Stage.ADMISSION_RECONCILIATION,
            VerificationFailure.Code.ADMISSION_REMAINED_PENDING,
            "Risk admission remained pending until the verifier deadline");
    try {
      return Optional.of(
          gateway.lookup(
              scenario.command().commandId().toString(),
              min(remaining, LOOKUP_ATTEMPT_TIMEOUT)));
    } catch (StatusRuntimeException failure) {
      if (Status.fromThrowable(failure).getCode() != Status.Code.UNAVAILABLE) {
        throw new VerificationFailure(
            VerificationFailure.Stage.ADMISSION_RECONCILIATION,
            VerificationFailure.Code.ADMISSION_RECONCILIATION_FAILED,
            "Risk reconciliation failed with gRPC status "
                + Status.fromThrowable(failure).getCode(),
            failure);
      }
      waitForNextLookup(deadline);
      return Optional.empty();
    }
  }

  private void waitForNextLookup(VerificationDeadline deadline) {
    final Duration remaining =
        deadline.requireRemaining(
            VerificationFailure.Stage.ADMISSION_RECONCILIATION,
            VerificationFailure.Code.ADMISSION_REMAINED_PENDING,
            "Risk admission remained pending until the verifier deadline");
    try {
      sleeper.sleep(min(remaining, POLL_INTERVAL));
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new VerificationFailure(
          VerificationFailure.Stage.ADMISSION_RECONCILIATION,
          VerificationFailure.Code.ADMISSION_RECONCILIATION_FAILED,
          "Risk reconciliation wait was interrupted",
          interrupted);
    }
  }

  private static Duration min(Duration left, Duration right) {
    return left.compareTo(right) <= 0 ? left : right;
  }

  private static void sleepThread(Duration duration) throws InterruptedException {
    TimeUnit.NANOSECONDS.sleep(duration.toNanos());
  }

  record SubmissionObservation(
      Status.Code grpcCode,
      Optional<OrderAdmissionResponse> response) {
    SubmissionObservation {
      Objects.requireNonNull(grpcCode, "gRPC code is required");
      Objects.requireNonNull(response, "response optional is required");
    }
  }

  @FunctionalInterface
  interface Sleeper {
    void sleep(Duration duration) throws InterruptedException;
  }

  interface RiskGateway {
    OrderAdmissionResponse submit(NewOrderCommand request, Duration timeout);

    GetAdmissionOutcomeResponse lookup(String commandId, Duration timeout);
  }

  private static final class GrpcRiskGateway implements RiskGateway {
    private final OrderAdmissionServiceGrpc.OrderAdmissionServiceBlockingStub stub;

    private GrpcRiskGateway(ManagedChannel channel) {
      stub =
          OrderAdmissionServiceGrpc.newBlockingStub(
              Objects.requireNonNull(channel, "Risk channel is required"));
    }

    @Override
    public OrderAdmissionResponse submit(NewOrderCommand request, Duration timeout) {
      return stub.withDeadlineAfter(timeout.toNanos(), TimeUnit.NANOSECONDS)
          .submitNewOrder(request);
    }

    @Override
    public GetAdmissionOutcomeResponse lookup(String commandId, Duration timeout) {
      final GetAdmissionOutcomeRequest request =
          GetAdmissionOutcomeRequest.newBuilder().setCommandId(commandId).build();
      return stub.withDeadlineAfter(timeout.toNanos(), TimeUnit.NANOSECONDS)
          .getAdmissionOutcome(request);
    }
  }
}
