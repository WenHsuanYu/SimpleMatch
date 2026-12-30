package com.simplematch.accountservice.matching;

/** Describes whether a final Matching Event changed Account Authority state or was replayed. */
public enum MatchingEventOutcome {
  APPLIED,
  DUPLICATE
}
