package com.simplematch.riskservice.admission;

/** Idempotent account reservation response returned by the risk adapter. */
public record ReservationOutcome(
    boolean accepted, String reasonCode, String reasonDetail) {
  /** Shared accepted account result. */
  public static final ReservationOutcome ACCEPTED = new ReservationOutcome(true, "", "");

  /** Creates a stable rejected account result. */
  public static ReservationOutcome rejected(String reasonCode, String reasonDetail) {
    return new ReservationOutcome(false, reasonCode, reasonDetail);
  }
}
