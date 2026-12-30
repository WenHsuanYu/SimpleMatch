package com.simplematch.tradingquery.security;

/** Lifecycle status of a registered Trading Query API principal. */
public enum QueryPrincipalStatus {
  /** Permits authentication using an enabled, unexpired credential. */
  ACTIVE,
  /** Suspends authentication without transferring identity or grants. */
  DISABLED,
  /** Permanently retires the principal identity. */
  RETIRED
}
