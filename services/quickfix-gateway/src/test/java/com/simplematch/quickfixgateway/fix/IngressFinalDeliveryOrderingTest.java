package com.simplematch.quickfixgateway.fix;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.simplematch.quickfixgateway.domain.OrderSide;
import com.simplematch.quickfixgateway.domain.OrderType;
import com.simplematch.quickfixgateway.domain.TimeInForce;
import com.simplematch.quickfixgateway.risk.RiskSubmissionClient;
import com.simplematch.quickfixgateway.risk.RiskSubmissionResult;
import com.simplematch.quickfixgateway.store.JdbcFixDeliveryStore;
import com.simplematch.quickfixgateway.wal.DurableIntentStore;
import com.simplematch.quickfixgateway.wal.FixSessionIdentity;
import com.simplematch.quickfixgateway.wal.WalCommand;
import com.simplematch.quickfixgateway.wal.WalMetadata;
import com.simplematch.quickfixgateway.wal.WalOrderReference;
import com.simplematch.quickfixgateway.wal.WalOrderTerms;
import com.simplematch.quickfixgateway.wal.WalRecord;
import com.simplematch.quickfixgateway.wal.WalRecoveryState;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import quickfix.FieldNotFound;
import quickfix.Message;
import quickfix.SessionID;
import quickfix.field.Account;
import quickfix.field.ClOrdID;
import quickfix.field.ExecType;
import quickfix.field.HandlInst;
import quickfix.field.OrdType;
import quickfix.field.OrderQty;
import quickfix.field.Price;
import quickfix.field.Side;
import quickfix.field.Symbol;
import quickfix.field.TransactTime;
import quickfix.fix44.NewOrderSingle;

/** Exercises the ingress and asynchronous delivery seams without an external database. */
class IngressFinalDeliveryOrderingTest {
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void riskCanPublishBeforeReplyButFinalDeliveryWaitsForPendingNew(boolean unknown)
      throws Exception {
    verifyOrdering(unknown, false);
  }

  @Test
  void failedPendingNewLeavesFinalDeliveryBlocked() throws Exception {
    verifyOrdering(false, true);
  }

  private void verifyOrdering(boolean unknown, boolean initialSendFailure) throws Exception {
    final Instant now = Instant.parse("2024-03-27T08:09:10Z");
    final var session = new SessionID("FIX.4.4", "XTAI", "T123402");
    final var record = new WalRecord(
        new WalMetadata("0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c11", now.toEpochMilli(),
            "quickfix-gateway"),
        new FixSessionIdentity("T123402", "XTAI", session.toString()),
        new WalOrderReference("O-C1", "C1", "", "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c13",
            "1234"),
        new WalCommand.NewOrder(new WalOrderTerms("AAPL", OrderSide.BUY, "10", "101.25",
            OrderType.LIMIT, TimeInForce.ROD)));
    final String orderId = record.recordId();
    final var entry = new DurableIntentStore.Entry(record, orderId, WalRecoveryState.UNKNOWN,
        "", "");
    final var store = mock(DurableIntentStore.class);
    when(store.claimWhenPermitted(any(), any(), any())).thenAnswer(call -> {
      assertThat(((BooleanSupplier) call.getArgument(2)).getAsBoolean()).isTrue();
      return Optional.of(new DurableIntentStore.Claim(DurableIntentStore.ClaimType.FIRST, entry));
    });
    final var registry = new OrderSessionRegistry();
    final var deliveries = mock(JdbcFixDeliveryStore.class);
    final List<Character> reports = new ArrayList<>();
    final List<FixDeliveryIntent> pending = new ArrayList<>();
    when(deliveries.findPending(anyInt())).thenAnswer(call -> List.copyOf(pending));
    when(deliveries.markSent(any(), any(), anyLong())).thenReturn(true);
    final var dispatcher = FixDeliveryDispatcher.builder(
            deliveries,
            (recipient, message) -> reports.add(field(message, ExecType.FIELD).charAt(0)),
            registry)
        .clock(Clock.fixed(now, ZoneOffset.UTC))
        .maximumBatchSize(10)
        .build();
    final Runnable dispatchWithoutWaiting = () -> assertTimeoutPreemptively(
        Duration.ofSeconds(2), dispatcher::dispatchPendingIntents);
    final var risk = mock(RiskSubmissionClient.class);
    when(risk.submitNewOrder(any())).thenAnswer(call -> {
      assertThat(registry.find(orderId)).as("route available before Risk replies").isPresent();
      final var route = registry.find(orderId).orElseThrow();
      assertThat(route.sessionId()).isEqualTo(session);
      assertThat(route.accountId()).isEqualTo(record.accountId());
      pending.add(new FixDeliveryIntent(
          new FixDeliveryIdentity("e".repeat(40), 0),
          new FixDeliveryRecipient(UUID.fromString(orderId), session, route.order()),
          FixDeliveryReport.lifecycle(
              new FixDeliveryReport.ReportHeader("cancelled", '4', '4', ""),
              new FixDeliveryReport.OrderProgress(0, 10, 0)),
          0, 42, now.toEpochMilli()));
      // A later delivery for the same order must not bypass the blocked first delivery.
      pending.add(new FixDeliveryIntent(
          new FixDeliveryIdentity("a".repeat(40), 0),
          new FixDeliveryRecipient(UUID.fromString(orderId), session, route.order()),
          FixDeliveryReport.lifecycle(
              new FixDeliveryReport.ReportHeader("later", '0', '0', ""),
              new FixDeliveryReport.OrderProgress(0, 10, 0)),
          0, 43, now.toEpochMilli()));
      dispatchWithoutWaiting.run();
      assertThat(reports).isEmpty();
      if (unknown) {
        throw new IllegalStateException("Risk reply lost after publication");
      }
      return new RiskSubmissionResult(orderId, RiskSubmissionResult.Outcome.ACCEPTED, "", "");
    });
    final var handler = QuickFixIngressTestFixture.composer(store, risk, (recipient, message) -> {
      // Exercise a dispatcher thread while the initial FIX response is still being sent.
      dispatchWithoutWaiting.run();
      assertThat(reports).isEmpty();
      if (initialSendFailure) {
        throw new IllegalStateException("Pending New send failed");
      }
      reports.add(field(message, ExecType.FIELD).charAt(0));
      assertThat(field(message, 17)).startsWith(unknown ? "UN-" : "E-");
    }).registry(registry).clock(Clock.fixed(now, ZoneOffset.UTC)).build();
    final var order = new NewOrderSingle(new ClOrdID("C1"),
        new Side('1'),
        new TransactTime(java.time.LocalDateTime.ofInstant(now, ZoneOffset.UTC)),
        new OrdType(OrdType.LIMIT));
    order.getHeader().setString(50, "1234");
    order.set(new HandlInst('1'));
    order.set(new Symbol("AAPL"));
    order.set(new OrderQty(10));
    order.set(new Price(101.25));
    order.set(new Account(record.accountId()));

    if (initialSendFailure) {
      assertThatThrownBy(() -> handler.handle(order, session))
          .isInstanceOf(IllegalStateException.class)
          .hasMessage("Pending New send failed");
      dispatcher.dispatchPendingIntents();
      assertThat(reports).isEmpty();
      return;
    }
    handler.handle(order, session);
    assertThat(reports).containsExactly('A');
    dispatcher.dispatchPendingIntents();
    assertThat(reports).containsExactly('A', '4', '0');
    assertThat(registry.find(orderId).orElseThrow().currentOrdStatus()).isEqualTo('0');
  }

  private static String field(Message message, int tag) {
    try {
      return message.getString(tag);
    } catch (FieldNotFound failure) {
      throw new AssertionError(failure);
    }
  }
}
