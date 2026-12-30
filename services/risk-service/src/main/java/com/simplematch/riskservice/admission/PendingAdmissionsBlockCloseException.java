package com.simplematch.riskservice.admission;

/** Signals that unresolved PENDING admissions prevent Close Barrier publication. */
public final class PendingAdmissionsBlockCloseException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  /** Creates the retryable close precondition failure for one trading session. */
  public PendingAdmissionsBlockCloseException(String tradingSessionId) {
    super("Unresolved pending admissions block closing trading session " + tradingSessionId);
  }
}
