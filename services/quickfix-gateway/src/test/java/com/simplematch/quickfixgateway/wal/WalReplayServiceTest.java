package com.simplematch.quickfixgateway.wal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.simplematch.contracts.common.v2.OrderType;
import com.simplematch.contracts.common.v2.Side;
import com.simplematch.contracts.common.v2.TimeInForce;
import com.simplematch.contracts.orders.v2.CancelOrderCommand;
import com.simplematch.contracts.orders.v2.NewOrderCommand;
import com.simplematch.quickfixgateway.fix.OrderSessionRegistry;
import com.simplematch.quickfixgateway.risk.RiskReconciliationClient;
import com.simplematch.quickfixgateway.risk.RiskReconciliationResult;
import com.simplematch.quickfixgateway.risk.RiskSubmissionClient;
import com.simplematch.quickfixgateway.risk.RiskSubmissionResult;
import com.simplematch.quickfixgateway.risk.RiskTestSupport;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;
import org.slf4j.LoggerFactory;
import quickfix.SessionID;

class WalReplayServiceTest {
  private static final String COMMAND_ID = "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c11";
  private static final String ORDER_ID = "O-C1";
  private static final String ACCOUNT_ID = "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c13";

  @TempDir Path tempDir;

  @Test
  void replaySummaryRetainsItsLogTemplateLevelAndPositionalArguments() throws Exception {
    try (WalAppender wal = wal("empty-summary")) {
      final WalRecoveryJournal states = states(wal);
      final Logger logger = (Logger) LoggerFactory.getLogger(WalReplayService.class);
      final ListAppender<ILoggingEvent> appender = new ListAppender<>();
      appender.start();
      logger.addAppender(appender);
      try {
        assertThat(replay(wal, states, mock(RiskSubmissionClient.class),
            mock(RiskReconciliationClient.class), new OrderSessionRegistry()).replayAll())
            .isZero();

        final ILoggingEvent summary = appender.list.stream()
            .filter(event -> event.getMessage().contains("non-terminal WAL records"))
            .findFirst().orElseThrow();
        assertThat(summary.getLevel()).isEqualTo(Level.INFO);
        assertThat(summary.getMessage())
            .isEqualTo("recovered {} non-terminal WAL records from {} using state journal {}");
        assertThat(summary.getArgumentArray())
            .containsExactly(0, wal.walPath(), states.path());
      } finally {
        logger.detachAppender(appender);
        appender.stop();
      }
    }
  }

  @Test
  void unknownOutcomeAfterFirstRiskSubmissionDoesNotClaimResubmission() throws Exception {
    try (WalAppender wal = wal("unknown-first-submit")) {
      final WalRecoveryJournal states = states(wal);
      wal.appendAndFlush(newOrder());
      final RiskSubmissionClient risk = mock(RiskSubmissionClient.class);
      when(risk.submitNewOrder(any(NewOrderCommand.class)))
          .thenReturn(new RiskSubmissionResult(ORDER_ID, RiskSubmissionResult.Outcome.UNKNOWN,
              "", ""));

      assertThatThrownBy(() -> replay(wal, states, risk,
          mock(RiskReconciliationClient.class), new OrderSessionRegistry()).replayAll())
          .isInstanceOf(IllegalStateException.class)
          .hasMessage(
              "Risk outcome is still unknown after the Gateway attempted to submit "
                  + "the WAL command to Risk. commandId=" + COMMAND_ID);
    }
  }

  @Test
  void pendingRecoveryWithoutReconciliationDoesNotClaimAnUnknownRiskOutcome() throws Exception {
    try (WalAppender wal = wal("pending-needs-reconciliation")) {
      final WalRecoveryJournal states = states(wal);
      wal.appendAndFlush(newOrder());
      states.appendAndFlush(COMMAND_ID, WalRecoveryState.PENDING);
      final RiskSubmissionClient risk = mock(RiskSubmissionClient.class);

      assertThatThrownBy(() -> new WalReplayService(wal, RiskTestSupport.submitter(risk))
          .replayAll())
          .isInstanceOf(IllegalStateException.class)
          .hasMessage(
              "WAL recovery requires a Risk reconciliation client. commandId=" + COMMAND_ID);
      verifyNoInteractions(risk);
    }
  }

  @Test
  void terminalAcceptedStateSkipsRemoteWorkAndRestoresSession() throws Exception {
    try (WalAppender wal = wal("accepted")) {
      final WalRecoveryJournal states = states(wal);
      final WalRecord record = newOrder();
      wal.appendAndFlush(record);
      states.appendAndFlush(COMMAND_ID, WalRecoveryState.ACCEPTED);
      final RiskSubmissionClient risk = mock(RiskSubmissionClient.class);
      final RiskReconciliationClient reconciliation = mock(RiskReconciliationClient.class);
      final OrderSessionRegistry registry = new OrderSessionRegistry();

      assertThat(replay(wal, states, risk, reconciliation, registry).replayAll()).isEqualTo(1);

      verifyNoInteractions(risk, reconciliation);
      assertThat(registry.find(ORDER_ID)).isPresent();
    }
  }

  @Test
  void pendingRiskStateIsRecordedWithoutResubmission() throws Exception {
    try (WalAppender wal = wal("pending")) {
      final WalRecoveryJournal states = states(wal);
      wal.appendAndFlush(newOrder());
      states.appendAndFlush(COMMAND_ID, WalRecoveryState.UNKNOWN);
      final RiskSubmissionClient risk = mock(RiskSubmissionClient.class);
      final RiskReconciliationClient reconciliation = mock(RiskReconciliationClient.class);
      when(reconciliation.lookup(COMMAND_ID))
          .thenReturn(reconciliation(RiskReconciliationResult.Outcome.PENDING));
      final OrderSessionRegistry registry = new OrderSessionRegistry();

      assertThat(replay(wal, states, risk, reconciliation, registry).replayAll()).isEqualTo(1);

      verifyNoInteractions(risk);
      assertThat(states.readLatest()).containsEntry(COMMAND_ID, WalRecoveryState.PENDING);
      assertThat(registry.find(ORDER_ID)).isPresent();
    }
  }

  @Test
  void acceptedRiskStateIsRecordedWithoutResubmission() throws Exception {
    try (WalAppender wal = wal("reconciled-accepted")) {
      final WalRecoveryJournal states = states(wal);
      wal.appendAndFlush(newOrder());
      states.appendAndFlush(COMMAND_ID, WalRecoveryState.UNKNOWN);
      final RiskSubmissionClient risk = mock(RiskSubmissionClient.class);
      final RiskReconciliationClient reconciliation = mock(RiskReconciliationClient.class);
      when(reconciliation.lookup(COMMAND_ID))
          .thenReturn(reconciliation(RiskReconciliationResult.Outcome.ACCEPTED));
      final OrderSessionRegistry registry = new OrderSessionRegistry();

      assertThat(replay(wal, states, risk, reconciliation, registry).replayAll()).isEqualTo(1);

      verifyNoInteractions(risk);
      assertThat(states.readLatest()).containsEntry(COMMAND_ID, WalRecoveryState.ACCEPTED);
      assertThat(registry.find(ORDER_ID)).isPresent();
    }
  }

  @Test
  void unmarkedCommandIsMarkedUnknownBeforeFirstSubmission() throws Exception {
    try (WalAppender wal = wal("unmarked")) {
      final WalRecoveryJournal states = states(wal);
      wal.appendAndFlush(newOrder());
      final RiskSubmissionClient risk = mock(RiskSubmissionClient.class);
      final RiskReconciliationClient reconciliation = mock(RiskReconciliationClient.class);
      when(risk.submitNewOrder(any(NewOrderCommand.class)))
          .thenAnswer(
              invocation -> {
                assertThat(states.readLatest())
                    .containsEntry(COMMAND_ID, WalRecoveryState.UNKNOWN);
                final NewOrderCommand command = invocation.getArgument(0);
                return new RiskSubmissionResult(
                    command.getOrderId(), RiskSubmissionResult.Outcome.ACCEPTED, "", "");
              });
      final OrderSessionRegistry registry = new OrderSessionRegistry();

      assertThat(replay(wal, states, risk, reconciliation, registry).replayAll()).isEqualTo(1);

      final ArgumentCaptor<NewOrderCommand> command =
          ArgumentCaptor.forClass(NewOrderCommand.class);
      verify(risk).submitNewOrder(command.capture());
      verifyNoInteractions(reconciliation);
      assertThat(command.getValue().getCommandId()).isEqualTo(COMMAND_ID);
      assertThat(UUID.fromString(command.getValue().getOrderId())).isNotNull();
      assertThat(states.readLatest()).containsEntry(COMMAND_ID, WalRecoveryState.ACCEPTED);
      assertThat(registry.find(ORDER_ID)).isPresent();
    }
  }

  @Test
  void notFoundUnknownCommandIsSubmittedWithSameCommandIdentity() throws Exception {
    try (WalAppender wal = wal("not-found")) {
      final WalRecoveryJournal states = states(wal);
      wal.appendAndFlush(newOrder());
      states.appendAndFlush(COMMAND_ID, WalRecoveryState.UNKNOWN);
      final RiskSubmissionClient risk = mock(RiskSubmissionClient.class);
      final RiskReconciliationClient reconciliation = mock(RiskReconciliationClient.class);
      when(reconciliation.lookup(COMMAND_ID))
          .thenReturn(reconciliation(RiskReconciliationResult.Outcome.NOT_FOUND));
      when(risk.submitNewOrder(any(NewOrderCommand.class)))
          .thenAnswer(
              invocation -> {
                final NewOrderCommand command = invocation.getArgument(0);
                return new RiskSubmissionResult(
                    command.getOrderId(), RiskSubmissionResult.Outcome.ACCEPTED, "", "");
              });
      final OrderSessionRegistry registry = new OrderSessionRegistry();

      assertThat(replay(wal, states, risk, reconciliation, registry).replayAll()).isEqualTo(1);

      final ArgumentCaptor<NewOrderCommand> command =
          ArgumentCaptor.forClass(NewOrderCommand.class);
      verify(risk).submitNewOrder(command.capture());
      assertThat(command.getValue().getCommandId()).isEqualTo(COMMAND_ID);
      assertThat(UUID.fromString(command.getValue().getOrderId())).isNotNull();
      assertThat(states.readLatest()).containsEntry(COMMAND_ID, WalRecoveryState.ACCEPTED);
    }
  }

  @Test
  void locallyPendingCommandMissingFromRiskFailsClosed() throws Exception {
    try (WalAppender wal = wal("pending-missing")) {
      final WalRecoveryJournal states = states(wal);
      wal.appendAndFlush(newOrder());
      states.appendAndFlush(COMMAND_ID, WalRecoveryState.PENDING);
      final RiskSubmissionClient risk = mock(RiskSubmissionClient.class);
      final RiskReconciliationClient reconciliation = mock(RiskReconciliationClient.class);
      when(reconciliation.lookup(COMMAND_ID))
          .thenReturn(reconciliation(RiskReconciliationResult.Outcome.NOT_FOUND));

      assertThatThrownBy(
              () ->
                  replay(
                          wal,
                          states,
                          risk,
                          reconciliation,
                          new OrderSessionRegistry())
                      .replayAll())
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("Risk reports no admission for a locally pending command");

      verifyNoInteractions(risk);
    }
  }

  @Test
  void notFoundUnknownCancelRetainsOrderContextDuringSubmission() throws Exception {
    try (WalAppender wal = wal("cancel")) {
      final WalRecoveryJournal states = states(wal);
      final String cancelCommandId = UUID.randomUUID().toString();
      wal.appendAndFlush(newOrder());
      states.appendAndFlush(COMMAND_ID, WalRecoveryState.ACCEPTED);
      wal.appendAndFlush(cancel(cancelCommandId));
      states.appendAndFlush(cancelCommandId, WalRecoveryState.UNKNOWN);
      final RiskSubmissionClient risk = mock(RiskSubmissionClient.class);
      final RiskReconciliationClient reconciliation = mock(RiskReconciliationClient.class);
      when(reconciliation.lookup(cancelCommandId))
          .thenReturn(
              new RiskReconciliationResult(
                  cancelCommandId,
                  RiskReconciliationResult.Outcome.NOT_FOUND,
                  "",
                  "",
                  ""));
      when(risk.submitCancel(any(CancelOrderCommand.class)))
          .thenAnswer(
              invocation -> {
                final CancelOrderCommand command = invocation.getArgument(0);
                return new RiskSubmissionResult(
                    command.getOrderId(), RiskSubmissionResult.Outcome.ACCEPTED, "", "");
              });

      replay(wal, states, risk, reconciliation, new OrderSessionRegistry()).replayAll();

      final ArgumentCaptor<CancelOrderCommand> command =
          ArgumentCaptor.forClass(CancelOrderCommand.class);
      verify(risk).submitCancel(command.capture());
      assertThat(UUID.fromString(command.getValue().getOrderId())).isNotNull();
      assertThat(command.getValue().getInstrument().getSymbol()).isEqualTo("2330");
      assertThat(command.getValue().getSide()).isEqualTo(Side.SIDE_BUY);
    }
  }

  @Test
  void retiredV1WalStopsRecoveryBeforeAnyRemoteWork() throws Exception {
    try (WalAppender wal = wal("legacy-cancel")) {
      final WalRecoveryJournal states = states(wal);
      final String cancelCommandId = UUID.randomUUID().toString();
      wal.appendAndFlush(newOrder());
      states.appendAndFlush(COMMAND_ID, WalRecoveryState.ACCEPTED);
      wal.appendAndFlush(cancel(cancelCommandId));
      final List<String> lines = Files.readAllLines(wal.walPath(), StandardCharsets.UTF_8);
      final ObjectNode legacy = (ObjectNode) new ObjectMapper().readTree(lines.getLast());
      legacy.put("schemaVersion", "v1");
      legacy.remove("authenticatedSessionId");
      Files.write(
          wal.walPath(), List.of(lines.getFirst(), legacy.toString()), StandardCharsets.UTF_8);
      final byte[] originalBytes = Files.readAllBytes(wal.walPath());
      final RiskSubmissionClient risk = mock(RiskSubmissionClient.class);
      final RiskReconciliationClient reconciliation = mock(RiskReconciliationClient.class);

      assertThatThrownBy(
              () ->
                  replay(wal, states, risk, reconciliation, new OrderSessionRegistry()).replayAll())
          .isInstanceOf(WalReplayException.class)
          .hasMessageContaining("unsupported WAL schema version: v1");

      verifyNoInteractions(risk, reconciliation);
      assertThat(Files.readAllBytes(wal.walPath())).isEqualTo(originalBytes);
    }
  }

  private WalAppender wal(String name) {
    return new WalAppender(tempDir.resolve(name + ".wal"), StandardCharsets.UTF_8);
  }

  private WalRecoveryJournal states(WalAppender wal) {
    return new WalRecoveryJournal(WalRecoveryJournal.pathFor(wal.walPath()));
  }

  private WalReplayService replay(
      WalAppender wal,
      WalRecoveryJournal states,
      RiskSubmissionClient risk,
      RiskReconciliationClient reconciliation,
      OrderSessionRegistry registry) {
    return new WalReplayService(
        wal, states, RiskTestSupport.submitter(risk), reconciliation, registry);
  }

  private RiskReconciliationResult reconciliation(RiskReconciliationResult.Outcome outcome) {
    return new RiskReconciliationResult(COMMAND_ID, outcome, ORDER_ID, "", "");
  }

  private WalRecord newOrder() {
    return new WalRecord(
        new WalMetadata(WalMetadata.CURRENT_SCHEMA_VERSION, COMMAND_ID, 1L, "quickfix-gateway"),
        authenticatedSession(),
        new WalOrderReference(ORDER_ID, "C1", "", ACCOUNT_ID),
        new WalCommand.NewOrder(
            new WalOrderTerms(
                "2330",
                Side.SIDE_BUY,
                "10",
                "100",
                OrderType.ORDER_TYPE_LIMIT,
                TimeInForce.TIME_IN_FORCE_ROD)),
        new RawFixMessage("raw"));
  }

  private WalRecord cancel(String commandId) {
    return new WalRecord(
        new WalMetadata(
            WalMetadata.CURRENT_SCHEMA_VERSION, commandId, 2L, "quickfix-gateway"),
        authenticatedSession(),
        new WalOrderReference(ORDER_ID, "CXL-1", "C1", ACCOUNT_ID),
        new WalCommand.Cancel("2330", Side.SIDE_BUY),
        new RawFixMessage("8=FIX.4.4|35=F"));
  }

  private FixSessionIdentity authenticatedSession() {
    final SessionID sessionId = new SessionID("FIX.4.4", "SIMPLEMATCH", "CLIENT");
    return new FixSessionIdentity("CLIENT", "SIMPLEMATCH", sessionId.toString());
  }
}
