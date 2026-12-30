package com.simplematch.quickfixgateway.fix;

import com.simplematch.quickfixgateway.wal.DurableIntentStore;
import java.time.Instant;
import quickfix.SessionID;

/** Completes the accepted new-order path after Risk accepts durable admission. */
final class AcceptedNewOrderResponder {
  private final FixSessionMessageSender fixSessionMessageSender;
  private final FixMessageMapper fixMessageMapper;

  AcceptedNewOrderResponder(
      FixSessionMessageSender fixSessionMessageSender,
      FixMessageMapper fixMessageMapper) {
    this.fixSessionMessageSender = fixSessionMessageSender;
    this.fixMessageMapper = fixMessageMapper;
  }

  /** Sends the accepted order's Pending New acknowledgement. */
  void respond(DurableIntentStore.Entry entry, SessionID sessionId) {
    final var walRecord = entry.record();
    fixSessionMessageSender.send(sessionId, fixMessageMapper.buildPendingNew(
        FixOrderSnapshot.from(walRecord),
        new FixExecutionIdentity(
            new FixExecutionIdentity.ExecutionId("E-" + walRecord.recordId()),
            Instant.ofEpochMilli(walRecord.createdAtUnixMs()))));
  }
}
