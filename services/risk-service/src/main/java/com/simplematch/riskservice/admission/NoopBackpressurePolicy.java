package com.simplematch.riskservice.admission;

/** Admission policy used only when CDC delivery-lag backpressure is explicitly disabled. */
public final class NoopBackpressurePolicy implements BackpressurePolicy {
  /** Performs no rejection. */
  @Override
  public void check() {}
}
