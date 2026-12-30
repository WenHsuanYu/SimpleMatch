package com.simplematch.riskservice.admission;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configurator;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.Test;

class PendingAdmissionRecoveryLogContractTest {
  @Test
  void failedRecoveryPreservesIdentityFieldsWithoutClaimingAnUnverifiedPendingState() {
    final AccountReservationClient account = mock(AccountReservationClient.class);
    final AdmissionLifecycleTransactions transactions = mock(AdmissionLifecycleTransactions.class);
    final AdmissionCommand command = mock(AdmissionCommand.class);
    final AdmissionJournalEntry pending = mock(AdmissionJournalEntry.class);
    final AdmissionOrder order = mock(AdmissionOrder.class);
    final UUID commandId = UUID.fromString("01971cbe-0f5a-7c69-9d6c-8e7f6a5b4c30");
    final UUID orderId = UUID.fromString("01971cbe-0f5a-7c69-9d6c-8e7f6a5b4c31");
    final UUID accountId = UUID.fromString("01971cbe-0f5a-7c69-9d6c-8e7f6a5b4c32");
    final AdmissionIdentity identity =
        new AdmissionIdentity(
            new AdmissionIdentity.CommandId(commandId),
            new AdmissionIdentity.OrderId(orderId),
            new AdmissionIdentity.AccountId(accountId));
    final RuntimeException failure = new IllegalStateException("Account unavailable");
    when(transactions.findPendingOlderThan(any(Duration.class), eq(100)))
        .thenReturn(List.of(pending));
    when(pending.command()).thenReturn(command);
    when(command.identity()).thenReturn(identity);
    when(command.order()).thenReturn(order);
    when(account.reserve(command)).thenThrow(failure);

    final Logger logger = (Logger) LogManager.getLogger(PendingAdmissionRecovery.class);
    final List<LogEvent> events = new CopyOnWriteArrayList<>();
    final AbstractAppender appender =
        new AbstractAppender("test-capture", null, null, false, Property.EMPTY_ARRAY) {
          @Override
          public void append(LogEvent event) {
            events.add(event.toImmutable());
          }
        };
    appender.start();
    final Level previousLevel = logger.getLevel();
    Configurator.setLevel(logger.getName(), Level.ALL);
    logger.addAppender(appender);
    try {
      assertThat(new PendingAdmissionRecovery(account, transactions).recover())
          .isZero();

      assertThat(events).hasSize(1);
      final LogEvent warning = events.getFirst();
      assertThat(warning.getLevel()).isEqualTo(Level.WARN);
      assertThat(warning.getMessage().getFormattedMessage())
          .isEqualTo(
              "Pending admission recovery attempt failed: "
                  + "command_id=" + commandId
                  + " order_id=" + orderId
                  + " account_id=" + accountId
                  + " state_remains_pending=unknown");
      assertThat(warning.getMessage().getParameters())
          .containsExactly(commandId, orderId, accountId, failure);
      assertThat(warning.getThrown()).isSameAs(failure);
      verify(transactions, never()).finalizeAdmission(any(), any());
    } finally {
      logger.removeAppender(appender);
      Configurator.setLevel(logger.getName(), previousLevel);
      appender.stop();
    }
  }
}
