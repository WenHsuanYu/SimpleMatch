package com.simplematch.riskservice.admission;

/** Narrow remote account reservation port used outside risk database transactions. */
@FunctionalInterface
public interface AccountReservationClient {
  /**
   * Reserves account authority for a pending admission.
   *
   * <p>Account business denials, including remote invalid-request responses, return a rejected
   * outcome. Exceptions represent failures without an authoritative terminal decision and must
   * not be interpreted as business rejections after the Risk journal contains PENDING.
   */
  ReservationOutcome reserve(AdmissionCommand command);
}
