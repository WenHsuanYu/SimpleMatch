package com.simplematch.riskservice.admission;

import java.util.Optional;
import java.util.UUID;
import org.springframework.stereotype.Service;

/** Coordinates the durable admission saga without holding a database transaction across RPC. */
@Service
public class OrderAdmissionService {
  private final AdmissionLifecycleTransactions lifecycleTransactions;
  private final AccountReservationClient account;
  private final BackpressurePolicy backpressure;

  /** Creates the transport-independent admission application service. */
  public OrderAdmissionService(
      AdmissionLifecycleTransactions lifecycleTransactions,
      AccountReservationClient account,
      BackpressurePolicy backpressure) {
    this.lifecycleTransactions = lifecycleTransactions;
    this.account = account;
    this.backpressure = backpressure;
  }

  /** Journals, calls account outside a transaction, then finalizes a validated admission. */
  public AdmissionResult admitNewOrder(AdmissionCommand validated) {
    backpressure.check();
    final AdmissionResult begun = lifecycleTransactions.beginAdmission(validated);
    if (begun.state() != AdmissionState.PENDING) {
      return begun;
    }
    final ReservationOutcome reservation;
    try {
      reservation = account.reserve(validated);
    } catch (AdmissionValidationException unexpectedValidation) {
      // Keep a useful failure category, never the untrusted upstream message or cause chain.
      final Throwable underlying = unexpectedValidation.getCause();
      final String failureType =
          underlying == null ? "none" : underlying.getClass().getSimpleName();
      throw new AdmissionAccountFailureException(
          new IllegalStateException(
              "Account returned validation after pending journal commit; underlying failure type: "
                  + failureType));
    } catch (AdmissionConflictException
        | AdmissionUnavailableException
        | AdmissionInvariantException
        | AdmissionAccountFailureException knownFailure) {
      throw knownFailure;
    } catch (RuntimeException failure) {
      throw new AdmissionUnavailableException(failure);
    }
    return lifecycleTransactions.finalizeAdmission(
        validated.identity().commandId().value(), reservation);
  }

  /** Durably admits cancellation through the same durable journal and terminal outbox. */
  public AdmissionResult admitCancelOrder(AdmissionCommand validated) {
    backpressure.check();
    final AdmissionResult begun = lifecycleTransactions.beginAdmission(validated);
    if (begun.state() != AdmissionState.PENDING) {
      return begun;
    }
    return lifecycleTransactions.finalizeAdmission(
        validated.identity().commandId().value(), ReservationOutcome.ACCEPTED);
  }

  /** Returns the durable outcome currently visible for one admission command. */
  public Optional<AdmissionResult> findOutcome(UUID commandId) {
    return lifecycleTransactions.findAdmission(commandId);
  }
}
