package com.simplematch.quickfixgateway.fix;

import static quickfix.MessageUtils.getStringField;

import java.util.Objects;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import quickfix.Log;
import quickfix.LogFactory;
import quickfix.SessionID;
import quickfix.field.BeginSeqNo;
import quickfix.field.ClOrdID;
import quickfix.field.EndSeqNo;
import quickfix.field.ExecID;
import quickfix.field.ExecType;
import quickfix.field.MsgSeqNum;
import quickfix.field.MsgType;
import quickfix.field.PossDupFlag;
import quickfix.field.TestReqID;
import quickfix.fix44.ExecutionReport;
import quickfix.fix44.Heartbeat;
import quickfix.fix44.ResendRequest;

/** Observes raw incoming FIX messages before QuickFIX/J sequence validation. */
final class FixWireLogObserver implements LogFactory {
  private final LogFactory delegate;
  private final LinkedBlockingQueue<String> incomingMessages = new LinkedBlockingQueue<>();
  private final LinkedBlockingQueue<String> outgoingMessages = new LinkedBlockingQueue<>();

  FixWireLogObserver(LogFactory delegate) {
    this.delegate = Objects.requireNonNull(delegate, "delegate");
  }

  @Override
  public Log create(SessionID sessionId) {
    return new ObservingLog(delegate.create(sessionId));
  }

  void discardIncoming() {
    incomingMessages.clear();
  }

  void discardOutgoing() {
    outgoingMessages.clear();
  }

  String awaitSentResendRequest(int sequence, int timeoutSeconds) throws InterruptedException {
    return awaitMessage(outgoingMessages,
        message -> ResendRequest.MSGTYPE.equals(getStringField(message, MsgType.FIELD))
            && Integer.toString(sequence).equals(getStringField(message, BeginSeqNo.FIELD))
            && Integer.toString(sequence).equals(getStringField(message, EndSeqNo.FIELD)),
        timeoutSeconds);
  }

  String awaitResentExecutionReport(
      String clOrdId, int messageSequence, String executionId, int timeoutSeconds)
      throws InterruptedException {
    return awaitMessage(incomingMessages,
        message -> ExecutionReport.MSGTYPE.equals(getStringField(message, MsgType.FIELD))
            && clOrdId.equals(getStringField(message, ClOrdID.FIELD))
            && Integer.toString(messageSequence).equals(getStringField(message, MsgSeqNum.FIELD))
            && executionId.equals(getStringField(message, ExecID.FIELD))
            && "Y".equals(getStringField(message, PossDupFlag.FIELD)),
        timeoutSeconds);
  }

  String awaitHeartbeat(String testRequestId, int timeoutSeconds)
      throws InterruptedException {
    return awaitMessage(incomingMessages,
        message -> {
          final String type = getStringField(message, MsgType.FIELD);
          if ("3".equals(type) || "j".equals(type)
              || (ExecutionReport.MSGTYPE.equals(type)
                  && "8".equals(getStringField(message, ExecType.FIELD)))) {
            throw new AssertionError("FIX retry was rejected before its heartbeat probe");
          }
          return Heartbeat.MSGTYPE.equals(type)
              && testRequestId.equals(getStringField(message, TestReqID.FIELD));
        },
        timeoutSeconds);
  }

  private static String awaitMessage(
      LinkedBlockingQueue<String> messages,
      Predicate<String> predicate,
      int timeoutSeconds)
      throws InterruptedException {
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds);
    while (System.nanoTime() < deadline) {
      final long remainingNanos = deadline - System.nanoTime();
      final String message =
          messages.poll(
              Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remainingNanos)),
              TimeUnit.MILLISECONDS);
      if (message == null) {
        break;
      }
      if (predicate.test(message)) {
        return message;
      }
    }
    throw new AssertionError(
        "expected raw FIX protocol response was not observed before the deadline");
  }

  private final class ObservingLog implements Log {
    private final Log delegateLog;

    private ObservingLog(Log delegateLog) {
      this.delegateLog = delegateLog;
    }

    @Override
    public void clear() {
      incomingMessages.clear();
      outgoingMessages.clear();
      delegateLog.clear();
    }

    @Override
    public void onIncoming(String message) {
      delegateLog.onIncoming(message);
      final String type = getStringField(message, MsgType.FIELD);
      if (ExecutionReport.MSGTYPE.equals(type) || Heartbeat.MSGTYPE.equals(type)
          || "3".equals(type) || "j".equals(type)) {
        incomingMessages.add(message);
      }
    }

    @Override
    public void onOutgoing(String message) {
      delegateLog.onOutgoing(message);
      if (ResendRequest.MSGTYPE.equals(getStringField(message, MsgType.FIELD))) {
        outgoingMessages.add(message);
      }
    }

    @Override
    public void onEvent(String text) {
      delegateLog.onEvent(text);
    }

    @Override
    public void onErrorEvent(String text) {
      delegateLog.onErrorEvent(text);
    }

    @Override
    public void onWarnEvent(String text) {
      delegateLog.onWarnEvent(text);
    }
  }
}
