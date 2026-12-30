package com.simplematch.tradingquery.store;

/** Indicates that a query projection source offset cannot be applied contiguously. */
public final class ProjectionGapException extends IllegalStateException {
  /** Creates a gap diagnostic for one source position. */
  public ProjectionGapException(String message) {
    super(message);
  }
}
