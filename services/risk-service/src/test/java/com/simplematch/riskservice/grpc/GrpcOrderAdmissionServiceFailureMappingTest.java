package com.simplematch.riskservice.grpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.simplematch.contracts.TestStreamObserver;
import com.simplematch.proto.v1.VenueInstrument;
import com.simplematch.proto.v1.risk.AdmissionRejectReason;
import com.simplematch.proto.v1.risk.CancelOrderCommand;
import com.simplematch.proto.v1.risk.GetAdmissionOutcomeRequest;
import com.simplematch.proto.v1.risk.GetAdmissionOutcomeResponse;
import com.simplematch.proto.v1.risk.NewOrderCommand;
import com.simplematch.proto.v1.risk.OrderAdmissionResponse;
import com.simplematch.riskservice.admission.AdmissionAccountFailureException;
import com.simplematch.riskservice.admission.AdmissionBackpressureException;
import com.simplematch.riskservice.admission.AdmissionCommand;
import com.simplematch.riskservice.admission.AdmissionConflictException;
import com.simplematch.riskservice.admission.AdmissionFailure;
import com.simplematch.riskservice.admission.AdmissionInvariantException;
import com.simplematch.riskservice.admission.AdmissionResult;
import com.simplematch.riskservice.admission.AdmissionState;
import com.simplematch.riskservice.admission.AdmissionUnavailableException;
import com.simplematch.riskservice.admission.AdmissionValidationException;
import com.simplematch.riskservice.admission.OrderAdmissionService;
import io.grpc.Context;
import io.grpc.Status;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.UUID;
import java.util.stream.Stream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.dao.DuplicateKeyException;

class GrpcOrderAdmissionServiceFailureMappingTest {
  private static final Clock CLOCK =
      Clock.fixed(Instant.parse("2026-08-09T08:00:00Z"), ZoneOffset.UTC);
  private static final UUID COMMAND_ID =
      UUID.fromString("0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c11");
  private static final String ORDER_ID = "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c12";
  private static final String ACCOUNT_ID = "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c13";
  private static final String CANCEL_COMMAND_ID = "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c14";
  private static final VenueInstrument INSTRUMENT =
      VenueInstrument.newBuilder().setSymbol("2330").setVenueMic("XTAI").build();

  private static GrpcAdmissionCommandValidator passingValidator() {
    final GrpcAdmissionCommandValidator validator = mock(GrpcAdmissionCommandValidator.class);
    final AdmissionCommand command = mock(AdmissionCommand.class);
    when(validator.validate(any(NewOrderCommand.class))).thenReturn(command);
    when(validator.validateCancel(any(CancelOrderCommand.class))).thenReturn(command);
    return validator;
  }

  @DisplayName("cancelled gRPC context short-circuits before touching admission application service")
  @Test
  void cancelledContextRejectsWithoutCallingAdmissions() {
    final OrderAdmissionService admissions =
        mock(OrderAdmissionService.class);
    final GrpcOrderAdmissionService service =
        new GrpcOrderAdmissionService(admissions, passingValidator(), CLOCK);

    try (Context.CancellableContext cancelled = Context.current().withCancellation()) {
      cancelled.cancel(null);
      cancelled.run(() -> {
        final TestStreamObserver<OrderAdmissionResponse> newOrder = new TestStreamObserver<>();
        service.submitNewOrder(NewOrderCommand.getDefaultInstance(), newOrder);
        assertError(newOrder, Status.Code.CANCELLED, "client cancelled request");

        final TestStreamObserver<OrderAdmissionResponse> cancel = new TestStreamObserver<>();
        service.submitCancel(CancelOrderCommand.getDefaultInstance(), cancel);
        assertError(cancel, Status.Code.CANCELLED, "client cancelled request");

        final TestStreamObserver<GetAdmissionOutcomeResponse> outcome = new TestStreamObserver<>();
        service.getAdmissionOutcome(GetAdmissionOutcomeRequest.getDefaultInstance(), outcome);
        assertError(outcome, Status.Code.CANCELLED, "client cancelled request");
      });
    }
    verifyNoInteractions(admissions);
  }

  @DisplayName("new orders, cancels, and reconciliation classify failures consistently")
  @ParameterizedTest(name = "{0}")
  @MethodSource("failureCases")
  void submissionAndReconciliationUseTheSameSafeErrorStatus(
      String caseName, RuntimeException failure, Status.Code code, String description) {
    final OrderAdmissionService admissions =
        mock(OrderAdmissionService.class);
    when(admissions.admitNewOrder(any(AdmissionCommand.class))).thenThrow(failure);
    when(admissions.admitCancelOrder(any(AdmissionCommand.class))).thenThrow(failure);
    when(admissions.findOutcome(COMMAND_ID)).thenThrow(failure);
    final GrpcOrderAdmissionService service =
        new GrpcOrderAdmissionService(admissions, passingValidator(), CLOCK);

    final TestStreamObserver<OrderAdmissionResponse> newOrder = new TestStreamObserver<>();
    service.submitNewOrder(NewOrderCommand.getDefaultInstance(), newOrder);
    assertError(newOrder, code, description);

    final TestStreamObserver<OrderAdmissionResponse> cancel = new TestStreamObserver<>();
    service.submitCancel(CancelOrderCommand.getDefaultInstance(), cancel);
    assertError(cancel, code, description);

    final TestStreamObserver<GetAdmissionOutcomeResponse> reconciliation =
        new TestStreamObserver<>();
    service.getAdmissionOutcome(
        GetAdmissionOutcomeRequest.newBuilder().setCommandId(COMMAND_ID.toString()).build(),
        reconciliation);
    assertError(reconciliation, code, description);
  }

  @DisplayName("invalid submissions remain business rejections in the v2 protobuf response")
  @Test
  void invalidSubmissionsKeepTheirProtobufBusinessRejection() {
    final OrderAdmissionService admissions =
        mock(OrderAdmissionService.class);
    final GrpcAdmissionCommandValidator validator = mock(GrpcAdmissionCommandValidator.class);
    final AdmissionValidationException invalid =
        new AdmissionValidationException(AdmissionFailure.invalidCommand("invalid order facts"));
    when(validator.validate(any(NewOrderCommand.class))).thenThrow(invalid);
    when(validator.validateCancel(any(CancelOrderCommand.class))).thenThrow(invalid);
    final GrpcOrderAdmissionService service =
        new GrpcOrderAdmissionService(admissions, validator, CLOCK);
    final NewOrderCommand newOrderRequest =
        NewOrderCommand.newBuilder()
            .setCommandId(COMMAND_ID.toString())
            .setOrderId(ORDER_ID)
            .setAccountId(ACCOUNT_ID)
            .setInstrument(INSTRUMENT)
            .build();
    final CancelOrderCommand cancelRequest =
        CancelOrderCommand.newBuilder()
            .setCommandId(CANCEL_COMMAND_ID)
            .setOrderId(ORDER_ID)
            .setAccountId(ACCOUNT_ID)
            .setInstrument(INSTRUMENT)
            .build();

    final TestStreamObserver<OrderAdmissionResponse> newOrder = new TestStreamObserver<>();
    service.submitNewOrder(newOrderRequest, newOrder);
    assertBusinessRejection(newOrder, COMMAND_ID.toString());

    final TestStreamObserver<OrderAdmissionResponse> cancel = new TestStreamObserver<>();
    service.submitCancel(cancelRequest, cancel);
    assertBusinessRejection(cancel, CANCEL_COMMAND_ID);
  }

  @DisplayName(
      "durable rejected submissions retain the submitted instrument and authoritative identity")
  @Test
  void durableRejectedSubmissionsKeepTheirProtobufContract() {
    final OrderAdmissionService admissions =
        mock(OrderAdmissionService.class);
    final AdmissionResult rejected = mock(AdmissionResult.class);
    when(rejected.state()).thenReturn(AdmissionState.REJECTED);
    when(rejected.commandId()).thenReturn(COMMAND_ID);
    when(rejected.orderId()).thenReturn(UUID.fromString(ORDER_ID));
    when(rejected.accountId()).thenReturn(UUID.fromString(ACCOUNT_ID));
    when(rejected.reasonCode()).thenReturn("INVALID_COMMAND");
    when(rejected.reasonDetail()).thenReturn("invalid order facts");
    when(admissions.admitNewOrder(any(AdmissionCommand.class))).thenReturn(rejected);
    when(admissions.admitCancelOrder(any(AdmissionCommand.class))).thenReturn(rejected);
    final GrpcOrderAdmissionService service =
        new GrpcOrderAdmissionService(admissions, passingValidator(), CLOCK);
    final NewOrderCommand newOrderRequest =
        NewOrderCommand.newBuilder()
            .setCommandId(COMMAND_ID.toString())
            .setOrderId(ORDER_ID)
            .setAccountId(ACCOUNT_ID)
            .setInstrument(INSTRUMENT)
            .build();
    final CancelOrderCommand cancelRequest =
        CancelOrderCommand.newBuilder()
            .setCommandId(COMMAND_ID.toString())
            .setOrderId(ORDER_ID)
            .setAccountId(ACCOUNT_ID)
            .setInstrument(INSTRUMENT)
            .build();

    final TestStreamObserver<OrderAdmissionResponse> newOrder = new TestStreamObserver<>();
    service.submitNewOrder(newOrderRequest, newOrder);
    assertBusinessRejection(newOrder, COMMAND_ID.toString());

    final TestStreamObserver<OrderAdmissionResponse> cancel = new TestStreamObserver<>();
    service.submitCancel(cancelRequest, cancel);
    assertBusinessRejection(cancel, COMMAND_ID.toString());
  }

  @DisplayName("accepted new orders and cancels retain the existing v2 protobuf response")
  @Test
  void acceptedSubmissionsKeepTheirProtobufResponse() {
    final OrderAdmissionService admissions =
        mock(OrderAdmissionService.class);
    final AdmissionResult accepted = mock(AdmissionResult.class);
    when(accepted.state()).thenReturn(AdmissionState.ACCEPTED);
    when(accepted.commandId()).thenReturn(COMMAND_ID);
    when(accepted.orderId()).thenReturn(UUID.fromString("0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c12"));
    when(accepted.accountId()).thenReturn(UUID.fromString("0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c13"));
    when(accepted.routingSnapshotId()).thenReturn("routing-snapshot");
    when(accepted.routingPartition()).thenReturn(7);
    when(admissions.admitNewOrder(any(AdmissionCommand.class))).thenReturn(accepted);
    when(admissions.admitCancelOrder(any(AdmissionCommand.class))).thenReturn(accepted);
    final GrpcOrderAdmissionService service =
        new GrpcOrderAdmissionService(admissions, passingValidator(), CLOCK);

    final TestStreamObserver<OrderAdmissionResponse> newOrder = new TestStreamObserver<>();
    service.submitNewOrder(NewOrderCommand.getDefaultInstance(), newOrder);
    assertAccepted(newOrder);

    final TestStreamObserver<OrderAdmissionResponse> cancel = new TestStreamObserver<>();
    service.submitCancel(CancelOrderCommand.getDefaultInstance(), cancel);
    assertAccepted(cancel);
  }

  private static Stream<Arguments> failureCases() {
    return Stream.of(
        Arguments.of(
            "business identity conflict",
            new AdmissionConflictException(),
            Status.Code.ALREADY_EXISTS,
            "admission business identity already exists"),
        Arguments.of(
            "account dependency unavailable",
            new AdmissionUnavailableException(
                new IllegalStateException("secret dependency detail")),
            Status.Code.UNAVAILABLE,
            "account reservation is temporarily unavailable"),
        Arguments.of(
            "CDC backlog exceeds the bound",
            backpressure(AdmissionBackpressureException.Reason.BACKLOG_EXCEEDED),
            Status.Code.RESOURCE_EXHAUSTED,
            "admission capacity is temporarily limited"),
        Arguments.of(
            "CDC metric missing",
            backpressure(AdmissionBackpressureException.Reason.METRIC_MISSING),
            Status.Code.UNAVAILABLE,
            "admission availability cannot be determined"),
        Arguments.of(
            "CDC metric invalid",
            backpressure(AdmissionBackpressureException.Reason.METRIC_INVALID),
            Status.Code.UNAVAILABLE,
            "admission availability cannot be determined"),
        Arguments.of(
            "CDC metric stale",
            backpressure(AdmissionBackpressureException.Reason.METRIC_STALE),
            Status.Code.UNAVAILABLE,
            "admission availability cannot be determined"),
        Arguments.of(
            "CDC metric unavailable",
            backpressure(AdmissionBackpressureException.Reason.METRIC_UNAVAILABLE),
            Status.Code.UNAVAILABLE,
            "admission availability cannot be determined"),
        Arguments.of(
            "invalid backpressure reason",
            backpressure(null),
            Status.Code.INTERNAL,
            "risk request failed"),
        Arguments.of(
            "Account invariant failure",
            new AdmissionInvariantException(new IllegalStateException("internal account details")),
            Status.Code.INTERNAL,
            "risk request failed"),
        Arguments.of(
            "Account internal failure",
            new AdmissionAccountFailureException(new IllegalStateException("account data")),
            Status.Code.INTERNAL,
            "risk request failed"),
        Arguments.of(
            "unexpected database constraint",
            new DuplicateKeyException("sensitive database constraint detail"),
            Status.Code.INTERNAL,
            "risk request failed"),
        Arguments.of(
            "unexpected internal failure",
            new IllegalStateException("sensitive database details"),
            Status.Code.INTERNAL,
            "risk request failed"));
  }

  private static AdmissionBackpressureException backpressure(
      AdmissionBackpressureException.Reason reason) {
    return new AdmissionBackpressureException(reason, "sensitive diagnostic details");
  }

  private static void assertError(
      TestStreamObserver<?> observer, Status.Code expectedCode, String expectedDescription) {
    assertThat(observer.completed()).isFalse();
    assertThat(observer.value()).isNull();
    assertThat(observer.error()).isNotNull();
    final Status status = Status.fromThrowable(observer.error());
    assertThat(status.getCode()).isEqualTo(expectedCode);
    assertThat(status.getDescription()).isEqualTo(expectedDescription);
  }

  private static void assertAccepted(TestStreamObserver<OrderAdmissionResponse> observer) {
    assertThat(observer.completed()).isTrue();
    assertThat(observer.error()).isNull();
    assertThat(observer.value().hasAccepted()).isTrue();
    assertThat(observer.value().getAccepted().getCommandId()).isEqualTo(COMMAND_ID.toString());
    assertThat(observer.value().getAccepted().getRoutingPartition()).isEqualTo(7);
  }

  private static void assertBusinessRejection(
      TestStreamObserver<OrderAdmissionResponse> observer, String commandId) {
    assertThat(observer.error()).isNull();
    assertThat(observer.completed()).isTrue();
    assertThat(observer.value().hasAccepted()).isFalse();
    assertThat(observer.value().hasRejected()).isTrue();
    final var rejected = observer.value().getRejected();
    assertThat(rejected.getCommandId()).isEqualTo(commandId);
    assertThat(rejected.getOrderId()).isEqualTo(ORDER_ID);
    assertThat(rejected.getAccountId()).isEqualTo(ACCOUNT_ID);
    assertThat(rejected.getInstrument()).isEqualTo(INSTRUMENT);
    assertThat(rejected.getReason())
        .isEqualTo(AdmissionRejectReason.ADMISSION_REJECT_REASON_INVALID_COMMAND);
    assertThat(rejected.getReasonDetail()).isEqualTo("INVALID_COMMAND: invalid order facts");
    assertThat(rejected.getMetadata().getEventId()).isEqualTo(commandId);
    assertThat(rejected.getMetadata().getCorrelationId()).isEqualTo(commandId);
    assertThat(rejected.getMetadata().getSourceService()).isEqualTo("risk-service");
    assertThat(rejected.getMetadata().getCreatedAtUnixMs()).isEqualTo(CLOCK.millis());
  }
}
