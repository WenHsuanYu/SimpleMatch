package com.simplematch.quickfixgateway.wal;

import java.util.Objects;
import quickfix.SessionID;

/** FIX session identities carried by a durable inbound command. */
public record FixSessionIdentity(
    String senderCompId, String targetCompId, String authenticatedSessionId) {
  /** Requires FIX CompIDs and their complete authenticated session identity. */
  public FixSessionIdentity {
    senderCompId = WalValidation.requiredText(senderCompId, "sender_comp_id");
    targetCompId = WalValidation.requiredText(targetCompId, "target_comp_id");
    Objects.requireNonNull(authenticatedSessionId, "session_id");
    if (authenticatedSessionId.isBlank()) {
      throw new IllegalArgumentException("session_id must not be blank");
    }
    final SessionID parsed = new SessionID(authenticatedSessionId);
    requireAcceptorSession(parsed);
    if (!parsed.toString().equals(authenticatedSessionId)) {
      throw new IllegalArgumentException("Noncanonical FIX session identity");
    }
    if (!targetCompId.equals(parsed.getSenderCompID())
        || !senderCompId.equals(parsed.getTargetCompID())) {
      throw new IllegalArgumentException("session_id does not match FIX CompIDs");
    }
  }

  /** Rehydrates the exact authenticated session captured in the durable command. */
  public SessionID requireAuthenticatedSessionId() {
    return new SessionID(authenticatedSessionId);
  }

  /** Validates the provisioned exchange-side connection identity. */
  public static void requireAcceptorSession(SessionID session) {
    final String broker = session.getTargetCompID();
    if (!"FIX.4.4".equals(session.getBeginString())
        || !broker.matches("[TO][A-Z0-9]{6}")
        || !(broker.startsWith("T") ? "XTAI" : "ROCO").equals(session.getSenderCompID())
        || !session.equals(new SessionID("FIX.4.4", session.getSenderCompID(), broker))) {
      throw new IllegalArgumentException("Invalid seven-character FIX connection identity");
    }
  }
}
