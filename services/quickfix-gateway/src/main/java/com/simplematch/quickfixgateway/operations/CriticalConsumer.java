package com.simplematch.quickfixgateway.operations;

/** Critical `matching.events` consumers whose durable progress protects trading admission. */
public enum CriticalConsumer {
  /** The Trade Ledger consumer of durable trades and fills. */
  PERSISTENCE,
  /** The account reservation and position lifecycle consumer. */
  ACCOUNT,
  /** The FIX delivery-intent and client report consumer. */
  QUICKFIX
}
