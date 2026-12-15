package com.simplematch.tools.kubernetes;

/** Labels resources used by the current business verification. */
final class OwnedNamespace {
  static final String OWNER_LABEL = "simplematch.io/verification-run";

  private OwnedNamespace() {}
}
