package com.simplematch.quickfixgateway.fix;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.simplematch.contracts.v2.VenueMic;
import com.simplematch.quickfixgateway.domain.OrderSide;
import com.simplematch.quickfixgateway.domain.OrderType;
import com.simplematch.quickfixgateway.domain.TimeInForce;
import com.simplematch.quickfixgateway.risk.RiskCommandSubmitter;
import com.simplematch.quickfixgateway.risk.RiskSubmissionClient;
import com.simplematch.quickfixgateway.risk.RiskSubmissionResult;
import com.simplematch.quickfixgateway.wal.DurableIntentStore;
import com.simplematch.quickfixgateway.wal.FixCommandIntent;
import com.simplematch.quickfixgateway.wal.FixSessionIdentity;
import com.simplematch.quickfixgateway.wal.IntentStoreTestDatabase;
import com.simplematch.quickfixgateway.wal.WalCommand;
import com.simplematch.quickfixgateway.wal.WalMetadata;
import com.simplematch.quickfixgateway.wal.WalOrderReference;
import com.simplematch.quickfixgateway.wal.WalOrderTerms;
import com.simplematch.quickfixgateway.wal.WalRecord;
import com.simplematch.quickfixgateway.wal.WalRecoveryState;
import io.grpc.Status;
import java.time.Instant;
import java.time.LocalDate;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import quickfix.Message;
import quickfix.SessionID;
import quickfix.field.ExecType;
import quickfix.field.OrdStatus;
import quickfix.field.Text;

class RiskSubmissionResponderTest {
  private static final Instant NOW = Instant.parse("2024-03-27T08:09:10.123Z");
  private static final LocalDate TRADING_DAY = LocalDate.of(2024, 3, 27);
  private static final SessionID SESSION_ID =
      new SessionID("FIX.4.4", "XTAI", "T123402");
  private static final String ACCOUNT_ID = "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c13";
  private static final String NEW_COMMAND_ID = "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c11";
  private static final String CANCEL_COMMAND_ID = "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c12";
  private static final String UNKNOWN_OUTCOME_CLIENT_TEXT =
      "SYSTEM_ERROR: order outcome is pending confirmation; no client action is required";

  private DurableIntentStore store;

  @AfterEach
  void closeStore() {
    if (store != null) {
      store.close();
    }
  }

  @DisplayName("new-order transport failure remains an unknown Risk outcome")
  @Test
  void newOrderTransportFailureRemainsUnknown() throws Exception {
    final RiskSubmissionClient risk = mock(RiskSubmissionClient.class);
    final FixSessionMessageSender sender = mock(FixSessionMessageSender.class);
    final DurableIntentStore recoveryJournal = recoveryJournal();
    final WalRecord walRecord = claim(newOrderRecord());
    when(risk.submitNewOrder(any())).thenThrow(Status.UNAVAILABLE.asRuntimeException());
    final RiskSubmissionResponder responder = responder(risk, sender, recoveryJournal);
    final var rejected = new AtomicBoolean();

    final RiskSubmissionResult result = responder.submitNewOrder(
        SESSION_ID, walRecord, () -> rejected.set(true));

    assertThat(rejected.get()).isFalse();
    assertThat(result.outcome()).isEqualTo(RiskSubmissionResult.Outcome.UNKNOWN);
    assertThat(result.accepted()).isFalse();
    assertThat(result.rejected()).isFalse();
    assertThat(result.unknown()).isTrue();
    assertThat(recoveryJournal.recoveryEntries().stream()
        .filter(entry -> entry.record().recordId().equals(walRecord.recordId()))
        .map(DurableIntentStore.Entry::state)).containsExactly(WalRecoveryState.UNKNOWN);

    final ArgumentCaptor<Message> messageCaptor = ArgumentCaptor.forClass(Message.class);
    verify(sender).send(eq(SESSION_ID), messageCaptor.capture());
    final Message message = messageCaptor.getValue();
    assertThat(message.getChar(ExecType.FIELD)).isEqualTo('A');
    assertThat(message.getChar(OrdStatus.FIELD)).isEqualTo('A');
    assertThat(message.getString(Text.FIELD)).isEqualTo(UNKNOWN_OUTCOME_CLIENT_TEXT);
    assertThat(message.getString(Text.FIELD))
        .doesNotContain("RISK_UNAVAILABLE", "UNAVAILABLE", "risk-service");
    assertThat(result.reasonCode()).isEqualTo("RISK_UNAVAILABLE");
    assertThat(result.reasonText()).isEqualTo("risk-service submit failed");
  }

  @DisplayName("explicit Risk rejection remains a terminal business rejection")
  @Test
  void explicitRiskRejectionRemainsTerminal() throws Exception {
    final RiskSubmissionClient risk = mock(RiskSubmissionClient.class);
    final FixSessionMessageSender sender = mock(FixSessionMessageSender.class);
    final DurableIntentStore recoveryJournal = recoveryJournal();
    final WalRecord walRecord = claim(newOrderRecord());
    when(risk.submitNewOrder(any()))
        .thenReturn(
            new RiskSubmissionResult(
                "internal-order", RiskSubmissionResult.Outcome.REJECTED, "RISK_LIMIT", "available limit is insufficient"));
    final RiskSubmissionResponder responder = responder(risk, sender, recoveryJournal);
    final var rejected = new AtomicBoolean();

    final RiskSubmissionResult result = responder.submitNewOrder(SESSION_ID, walRecord, () -> {
      assertThat(recoveryJournal.recoveryEntries().stream()
          .filter(entry -> entry.record().recordId().equals(walRecord.recordId()))
          .map(DurableIntentStore.Entry::state)).containsExactly(WalRecoveryState.REJECTED);
      rejected.set(true);
    });

    assertThat(rejected.get()).isTrue();
    assertThat(result.outcome()).isEqualTo(RiskSubmissionResult.Outcome.REJECTED);
    assertThat(result.rejected()).isTrue();
    assertThat(result.unknown()).isFalse();
    assertThat(recoveryJournal.recoveryEntries().stream()
        .filter(entry -> entry.record().recordId().equals(walRecord.recordId()))
        .map(DurableIntentStore.Entry::state)).containsExactly(WalRecoveryState.REJECTED);

    final ArgumentCaptor<Message> messageCaptor = ArgumentCaptor.forClass(Message.class);
    verify(sender).send(eq(SESSION_ID), messageCaptor.capture());
    final Message message = messageCaptor.getValue();
    assertThat(message.getChar(ExecType.FIELD)).isEqualTo('8');
    assertThat(message.getChar(OrdStatus.FIELD)).isEqualTo('8');
    assertThat(message.getString(Text.FIELD))
        .isEqualTo("RISK_LIMIT: available limit is insufficient");
  }

  @DisplayName("cancel transport failure does not fabricate a terminal cancel rejection")
  @Test
  void cancelTransportFailureDoesNotFabricateRejection() {
    final RiskSubmissionClient risk = mock(RiskSubmissionClient.class);
    final FixSessionMessageSender sender = mock(FixSessionMessageSender.class);
    final DurableIntentStore recoveryJournal = recoveryJournal();
    final WalRecord order = claim(newOrderRecord());
    store.recordOutcome(order.recordId(), WalRecoveryState.ACCEPTED, "", "");
    final WalRecord walRecord = claim(cancelRecord());
    when(risk.submitCancel(any(), any())).thenThrow(Status.DEADLINE_EXCEEDED.asRuntimeException());
    final RiskSubmissionResponder responder = responder(risk, sender, recoveryJournal);

    final RiskSubmissionResult result =
        responder.submitCancelOrder(SESSION_ID, walRecord, order.recordId(), 'A');

    assertThat(result.outcome()).isEqualTo(RiskSubmissionResult.Outcome.UNKNOWN);
    assertThat(result.rejected()).isFalse();
    assertThat(result.unknown()).isTrue();
    assertThat(result.reasonCode()).isEqualTo("RISK_UNAVAILABLE");
    assertThat(recoveryJournal.recoveryEntries().stream()
        .filter(entry -> entry.record().recordId().equals(walRecord.recordId()))
        .map(DurableIntentStore.Entry::state)).containsExactly(WalRecoveryState.UNKNOWN);
    verifyNoInteractions(sender);
  }

  private RiskSubmissionResponder responder(
      RiskSubmissionClient risk,
      FixSessionMessageSender sender,
      DurableIntentStore recoveryJournal) {
    return new RiskSubmissionResponder(
        new RiskCommandSubmitter(risk), sender, new FixMessageMapper(), recoveryJournal);
  }

  private DurableIntentStore recoveryJournal() {
    store = new IntentStoreTestDatabase().open(TRADING_DAY, VenueMic.XTAI);
    return store;
  }

  private WalRecord claim(WalRecord record) {
    return store.claim(new FixCommandIntent(record.session(), record.orderReference(),
        record.command()), NOW).entry().record();
  }

  private WalRecord newOrderRecord() {
    return new WalRecord(
        new WalMetadata(
            NEW_COMMAND_ID,
            NOW.toEpochMilli(),
            "quickfix-gateway"),
        new FixSessionIdentity("T123402", "XTAI", "FIX.4.4:XTAI->T123402"),
        new WalOrderReference("O-C1", "C1", "", ACCOUNT_ID, "1234"),
        new WalCommand.NewOrder(
            new WalOrderTerms(
                "AAPL",
                OrderSide.BUY,
                "10",
                "101.25",
                OrderType.LIMIT,
                TimeInForce.ROD)));
  }

  private WalRecord cancelRecord() {
    return new WalRecord(
        new WalMetadata(
            CANCEL_COMMAND_ID,
            NOW.toEpochMilli(),
            "quickfix-gateway"),
        new FixSessionIdentity("T123402", "XTAI", "FIX.4.4:XTAI->T123402"),
        new WalOrderReference("O-C1", "CXL-1", "C1", ACCOUNT_ID, "1234"),
        new WalCommand.Cancel("AAPL", OrderSide.BUY));
  }
}
