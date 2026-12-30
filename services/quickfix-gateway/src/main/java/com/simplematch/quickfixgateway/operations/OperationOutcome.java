package com.simplematch.quickfixgateway.operations;

/** Durable audit outcome for one admission operation. */
public enum OperationOutcome {
  /** The command was approved or completed; OPEN records approval before publication separately. */
  ACCEPTED,
  /** The requested command was refused by safety policy or a terminal day close. */
  REJECTED
}
