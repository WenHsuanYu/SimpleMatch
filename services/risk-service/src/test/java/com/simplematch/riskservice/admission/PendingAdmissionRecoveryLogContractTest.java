package com.simplematch.riskservice.admission;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.ThrowableProxy;
import ch.qos.logback.core.read.ListAppender;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

class PendingAdmissionRecoveryLogContractTest {
  @Test
  void failedRecoveryPreservesIdentityFieldsWithoutClaimingAnUnverifiedPendingState() {
    final AdmissionJournalRepository journal = mock(AdmissionJournalRepository.class);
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
    when(journal.findPendingBefore(any(Instant.class), eq(100))).thenReturn(List.of(pending));
    when(pending.command()).thenReturn(command);
    when(command.identity()).thenReturn(identity);
    when(command.order()).thenReturn(order);
    when(account.reserve(command)).thenThrow(failure);

    final Logger logger = (Logger) LoggerFactory.getLogger(PendingAdmissionRecovery.class);
    final ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    logger.addAppender(appender);
    try {
      assertThat(new PendingAdmissionRecovery(
          journal, account, transactions,
          Clock.fixed(Instant.parse("2026-11-30T00:00:00Z"), ZoneOffset.UTC)).recover())
          .isZero();

      assertThat(appender.list).hasSize(1);
      final ILoggingEvent warning = appender.list.getFirst();
      assertThat(warning.getLevel()).isEqualTo(Level.WARN);
      assertThat(warning.getMessage())
          .isEqualTo(
              "Pending admission recovery attempt failed: "
                  + "command_id={} order_id={} account_id={} state_remains_pending=unknown");
      assertThat(warning.getArgumentArray()).containsExactly(commandId, orderId, accountId);
      assertThat(warning.getThrowableProxy()).isInstanceOf(ThrowableProxy.class);
      assertThat(((ThrowableProxy) warning.getThrowableProxy()).getThrowable()).isSameAs(failure);
      verifyNoInteractions(transactions);
    } finally {
      logger.detachAppender(appender);
      appender.stop();
    }
  }
}
