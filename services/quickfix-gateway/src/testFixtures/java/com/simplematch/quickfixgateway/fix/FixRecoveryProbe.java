package com.simplematch.quickfixgateway.fix;

import static com.simplematch.quickfixgateway.fix.PreparedFixSubmission.remainingSeconds;
import static org.assertj.core.api.Assertions.assertThat;
import static quickfix.MessageUtils.getStringField;

import com.simplematch.quickfixgateway.fix.PreparedFixSubmission.FixReceipt;
import java.time.Duration;
import quickfix.Session;
import quickfix.SessionID;
import quickfix.field.BeginSeqNo;
import quickfix.field.EndSeqNo;
import quickfix.field.MsgSeqNum;
import quickfix.field.OrigSendingTime;
import quickfix.field.TestReqID;
import quickfix.fix44.NewOrderSingle;
import quickfix.fix44.ResendRequest;
import quickfix.fix44.TestRequest;

/** Observes real retained-session recovery independently of Pod readiness. */
final class FixRecoveryProbe {
  private int logonCount;
  private int logoutCount;

  synchronized void onLogon() {
    logonCount++;
    notifyAll();
  }

  synchronized void onLogout() {
    logoutCount++;
    notifyAll();
  }

  record RetainedOrder(NewOrderSingle order, FixReceipt initial, FixReceipt completed) {}

  void recover(
      SessionID session, RetainedOrder retained, FixWireLogObserver observer, Duration budget)
      throws Exception {
    final NewOrderSingle order = retained.order();
    final FixReceipt initial = retained.initial();
    final FixReceipt completed = retained.completed();
    final long deadline = System.nanoTime() + budget.toNanos();
    assertThat(completed.clOrdId()).isEqualTo(initial.clOrdId());
    assertThat(completed.orderId()).isEqualTo(initial.orderId());
    assertThat(completed.execId()).isNotBlank().isNotEqualTo(initial.execId());
    assertThat(completed.msgSeqNum()).isGreaterThan(initial.msgSeqNum());
    assertThat(completed.execType()).isNotEqualTo('A');
    awaitReconnect(session, deadline);
    resend(session, initial, observer, deadline);
    resend(session, completed, observer, deadline);

    // The heartbeat proves continued processing; the runner checks durable business effects.
    observer.discardIncoming();
    final var retry = (NewOrderSingle) order.clone();
    remainingSeconds(deadline);
    assertThat(Session.sendToTarget(retry, session)).isTrue();
    assertThat(retry.getHeader().getInt(MsgSeqNum.FIELD))
        .isGreaterThan(order.getHeader().getInt(MsgSeqNum.FIELD));
    // FieldMap iteration compares the order body, excluding the session header and trailer.
    assertThat(retry.iterator()).toIterable().containsExactlyElementsOf(order);
    final String testRequestId = "gateway-recovery-" + initial.clOrdId();
    remainingSeconds(deadline);
    assertThat(Session.sendToTarget(new TestRequest(new TestReqID(testRequestId)), session))
        .isTrue();
    observer.awaitHeartbeat(testRequestId, remainingSeconds(deadline));
    remainingSeconds(deadline);
  }

  private static void resend(SessionID session, FixReceipt receipt, FixWireLogObserver observer,
      long deadline) throws Exception {
    observer.discardIncoming();
    observer.discardOutgoing();
    final int sequence = receipt.msgSeqNum();
    final var request = new ResendRequest(new BeginSeqNo(sequence), new EndSeqNo(sequence));
    remainingSeconds(deadline);
    assertThat(Session.sendToTarget(request, session)).isTrue();
    observer.awaitSentResendRequest(sequence, remainingSeconds(deadline));
    final var resent = observer.awaitResentExecutionReport(
        receipt.clOrdId(), sequence, receipt.execId(), remainingSeconds(deadline));
    assertThat(getStringField(resent, OrigSendingTime.FIELD)).isNotBlank();
    remainingSeconds(deadline);
  }

  private synchronized boolean reconnected() {
    return logonCount >= 2 && logoutCount > 0;
  }

  private synchronized void awaitReconnect(SessionID session, long deadline) throws Exception {
    while (true) {
      remainingSeconds(deadline);
      final var active = Session.lookupSession(session);
      if (reconnected() && active != null && active.isLoggedOn()) {
        return;
      }
      final long remainingMillis = (deadline - System.nanoTime()) / 1_000_000L;
      if (remainingMillis <= 0L) {
        remainingSeconds(deadline);
      }
      wait(Math.min(remainingMillis, 50L));
    }
  }
}
