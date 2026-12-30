package com.simplematch.riskservice.admission;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.UUID;
import org.junit.jupiter.api.Test;

/** Protects the application-level fast path for an equivalent terminal replay. */
class OrderAdmissionServiceReplayTest {
  @Test
  void terminalEquivalentReplayReturnsJournaledResultWithoutAccountOrSecondFinalization() {
    final AdmissionLifecycleTransactions lifecycle = mock(AdmissionLifecycleTransactions.class);
    final AccountReservationClient account = mock(AccountReservationClient.class);
    final BackpressurePolicy backpressure = mock(BackpressurePolicy.class);
    final AdmissionCommand validated = mock(AdmissionCommand.class);
    final AdmissionResult terminal = mock(AdmissionResult.class);
    final OrderAdmissionService service =
        new OrderAdmissionService(lifecycle, account, backpressure);

    when(lifecycle.beginAdmission(validated)).thenReturn(terminal);
    when(terminal.state()).thenReturn(AdmissionState.ACCEPTED);

    assertSame(terminal, service.admitNewOrder(validated));

    verify(backpressure).check();
    verify(lifecycle).beginAdmission(validated);
    verify(lifecycle, never())
        .finalizeAdmission(any(UUID.class), any(ReservationOutcome.class));
    verifyNoInteractions(account);
  }
}
