package com.simplematch.riskservice.admission;

/** Signals that the active trading session already has durable Close Barriers persisted. */
public final class TradingSessionClosedException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  /** Creates the fail-closed admission rejection after session close barriers exist. */
  public TradingSessionClosedException() {
    super("Trading session is closed for new admissions");
  }
}
