package com.simplematch.quickfixgateway.fix;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import com.simplematch.contracts.v2.VenueMic;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.quickfixgateway.domain.OrderSide;
import com.simplematch.quickfixgateway.domain.OrderType;
import com.simplematch.quickfixgateway.domain.TimeInForce;
import com.simplematch.quickfixgateway.operations.GatewayAdmissionAutomation;
import com.simplematch.quickfixgateway.operations.GatewayOperationalController;
import com.simplematch.quickfixgateway.operations.OperationalPolicy;
import com.simplematch.quickfixgateway.operations.TradingSystemStatusEvaluator;
import com.simplematch.quickfixgateway.operations.TradingSystemStatusFixtures;
import com.simplematch.quickfixgateway.risk.RiskCommandSubmitter;
import com.simplematch.quickfixgateway.risk.RiskReconciliationClient;
import com.simplematch.quickfixgateway.risk.RiskReconciliationResult;
import com.simplematch.quickfixgateway.risk.RiskSubmissionClient;
import com.simplematch.quickfixgateway.risk.RiskSubmissionResult;
import com.simplematch.quickfixgateway.store.JdbcOperationAuditStore;
import com.simplematch.quickfixgateway.test.FixMessageSnapshot;
import com.simplematch.quickfixgateway.wal.DurableIntentReplayService;
import com.simplematch.quickfixgateway.wal.DurableIntentStore;
import com.simplematch.quickfixgateway.wal.IntentStoreTestDatabase;
import com.simplematch.quickfixgateway.wal.WalRecord;
import com.simplematch.quickfixgateway.wal.WalRecoveryState;
import io.grpc.Status;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import quickfix.Message;
import quickfix.SessionID;
import quickfix.UnsupportedMessageType;
import quickfix.field.Account;
import quickfix.field.ClOrdID;
import quickfix.field.HandlInst;
import quickfix.field.MsgType;
import quickfix.field.OrdType;
import quickfix.field.OrderQty;
import quickfix.field.OrigClOrdID;
import quickfix.field.Price;
import quickfix.field.Side;
import quickfix.field.Symbol;
import quickfix.field.TransactTime;
import quickfix.fix44.NewOrderSingle;
import quickfix.fix44.OrderCancelRequest;

class InboundFixMessageHandlerTest {
  private static final LocalDate TRADING_DAY = LocalDate.of(2024, 3, 27);
  private static final Instant FIXED_INSTANT = Instant.parse("2024-03-27T08:09:10.123Z");
  private static final Clock FIXED_CLOCK = Clock.fixed(FIXED_INSTANT, ZoneOffset.UTC);
  private static final SessionID SESSION = new SessionID("FIX.4.4", "XTAI", "T123402");
  private static final String ACCOUNT_ID = "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c13";
  private static final String SECOND_ACCOUNT_ID = "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c14";

  private final IntentStoreTestDatabase database = new IntentStoreTestDatabase();

  private DurableIntentStore openStore() {
    return database.open(TRADING_DAY, VenueMic.XTAI);
  }

  @Nested
  class NewOrderBaselineAndForms {
    private DurableIntentStore walAppender;
    private RiskSubmissionClient riskSubmissionClient;
    private FixSessionMessageSender sender;
    private OrderSessionRegistry registry;
    private InboundFixMessageHandler handler;

    @BeforeEach
    void setUp() {
      walAppender = openStore();
      riskSubmissionClient = mock(RiskSubmissionClient.class);
      sender = mock(FixSessionMessageSender.class);
      registry = new OrderSessionRegistry();
      handler =
          QuickFixIngressTestFixture.composer(walAppender, riskSubmissionClient, sender)
              .registry(registry)
              .clock(FIXED_CLOCK)
              .build();
    }

    @AfterEach
    void tearDown() throws IOException {
      if (walAppender != null) {
        walAppender.close();
      }
    }

    @DisplayName("the new-order baseline writes WAL, submits v2 Risk, and sends Pending New")
    @Test
    void baselineWritesWalSubmitsV2RegistersStateAndSendsPendingNew() throws Exception {
      when(riskSubmissionClient.submitNewOrder(any(WalRecord.class)))
          .thenAnswer(
              invocation -> {
                try (var independent = openStore()) {
                  assertThat(independent.recoveryEntries())
                      .singleElement()
                      .satisfies(
                          entry -> {
                            assertThat(entry.state().name()).isEqualTo("UNKNOWN");
                            final WalRecord submitted = invocation.getArgument(0);
                            assertThat(entry.record().recordId()).isEqualTo(submitted.recordId());
                            assertThat(entry.canonicalOrderId())
                                .isEqualTo(submitted.recordId());
                            assertThat(registry.find(entry.canonicalOrderId())).isPresent();
                          });
                }
                return new RiskSubmissionResult(
                    "internal-order", RiskSubmissionResult.Outcome.ACCEPTED, "", "");
              });

      handler.handle(newNewOrder("C1", "AAPL", "10", "101.25"), SESSION);

      final List<WalRecord> walRecords = QuickFixIngressTestFixture.records(walAppender);
      assertThat(walRecords).hasSize(1);

      final WalRecord walRecord = walRecords.getFirst();
      assertThat(walRecord.recordId()).isNotBlank();
      assertUuidVersionSeven(walRecord.recordId());
      assertThat(walRecord.createdAtUnixMs()).isEqualTo(FIXED_INSTANT.toEpochMilli());
      assertThat(walRecord.sourceService()).isEqualTo("quickfix-gateway");
      assertThat(walRecord.senderCompId()).isEqualTo("T123402");
      assertThat(walRecord.targetCompId()).isEqualTo("XTAI");
      assertThat(walRecord.session().authenticatedSessionId()).isEqualTo(SESSION.toString());
      assertThat(walRecord.orderId()).isEqualTo("O-C1");
      assertThat(walRecord.clOrdId()).isEqualTo("C1");
      assertThat(walRecord.origClOrdId()).isEmpty();
      assertThat(walRecord.accountId()).isEqualTo(ACCOUNT_ID);
      assertThat(walRecord.symbol()).isEqualTo("AAPL");
      assertThat(walRecord.side()).contains(OrderSide.BUY);
      assertThat(walRecord.quantity()).isEqualTo("10");
      assertThat(walRecord.price()).isEqualTo("101.25");
      assertThat(walRecord.orderType()).contains(OrderType.LIMIT);
      assertThat(walRecord.tif()).contains(TimeInForce.ROD);

      final ArgumentCaptor<WalRecord> commandCaptor = ArgumentCaptor.forClass(WalRecord.class);
      verify(riskSubmissionClient).submitNewOrder(commandCaptor.capture());
      final WalRecord command = commandCaptor.getValue();
      final String canonicalOrderId = command.recordId();
      assertThat(command).isEqualTo(walRecord);
      assertThat(UUID.fromString(canonicalOrderId)).isNotNull();
      assertThat(canonicalOrderId).isNotEqualTo(walRecord.orderId());

      final OrderSessionState sessionState = registry.find(canonicalOrderId).orElseThrow();
      assertThat(sessionState.sessionId()).isEqualTo(SESSION);
      assertThat(sessionState.orderId()).isEqualTo("O-C1");
      assertThat(sessionState.accountId()).isEqualTo(ACCOUNT_ID);
      assertThat(sessionState.clOrdId()).isEqualTo("C1");
      assertThat(sessionState.symbol()).isEqualTo("AAPL");
      assertThat(sessionState.side()).isEqualTo(OrderSide.BUY);
      assertThat(sessionState.quantity()).isEqualTo("10");
      assertThat(sessionState.currentOrdStatus()).isEqualTo('A');

      final ArgumentCaptor<SessionID> sessionCaptor = ArgumentCaptor.forClass(SessionID.class);
      final ArgumentCaptor<Message> messageCaptor = ArgumentCaptor.forClass(Message.class);
      verify(sender).send(sessionCaptor.capture(), messageCaptor.capture());
      assertThat(sessionCaptor.getValue()).isEqualTo(SESSION);
      assertThat(FixMessageSnapshot.snapshot(messageCaptor.getValue(), 35, 37, 150, 39, 11, 55))
          .startsWith("35=8|37=O-C1|150=A|39=A|11=C1|55=AAPL");
      assertThat(
              FixMessageSnapshot.snapshot(
                  messageCaptor.getValue(),
                  MsgType.FIELD,
                  37,
                  17,
                  150,
                  39,
                  54,
                  151,
                  14,
                  6,
                  11,
                  55,
                  60))
          .isEqualTo(
              "35=8|37=O-C1|17=E-"
                  + walRecord.recordId()
                  + "|150=A|39=A|54=1|151=10|14=0|6=0|11=C1|55=AAPL|"
                  + "60=2024-03-27T08:09:10.123Z");
    }

    @DisplayName("the cancel flow does not affect the subsequent new-order baseline flow")
    @Test
    void cancelSupportDoesNotAlterSubsequentBaselinePath() throws Exception {
      when(riskSubmissionClient.submitNewOrder(any(WalRecord.class)))
          .thenReturn(
              new RiskSubmissionResult("accepted", RiskSubmissionResult.Outcome.ACCEPTED, "", ""));
      when(riskSubmissionClient.submitCancel(any(WalRecord.class), any()))
          .thenReturn(
              new RiskSubmissionResult("accepted", RiskSubmissionResult.Outcome.ACCEPTED, "", ""));

      handler.handle(newNewOrder("C1", "AAPL", "10", "101.25"), SESSION);
      handler.handle(newCancelRequest("C1", "CXL-1", ACCOUNT_ID), SESSION);
      final NewOrderSingle secondOrder = newNewOrder("C2", "MSFT", "20", "305.50");
      secondOrder.setChar(Side.FIELD, '2');
      secondOrder.setString(Account.FIELD, SECOND_ACCOUNT_ID);
      handler.handle(secondOrder, SESSION);

      final List<WalRecord> walRecords = QuickFixIngressTestFixture.records(walAppender);
      assertThat(walRecords).hasSize(3);
      assertUuidVersionSeven(walRecords.get(0).recordId());
      assertUuidVersionSeven(walRecords.get(1).recordId());
      assertUuidVersionSeven(walRecords.get(2).recordId());
      assertThat(walRecords).extracting(WalRecord::clOrdId).containsExactly("C1", "CXL-1", "C2");
      assertThat(walRecords.get(2).orderId()).isEqualTo("O-C2");
      assertThat(walRecords.get(2).side()).contains(OrderSide.SELL);

      final OrderSessionState secondOrderState =
          registry.find(walAppender.recoveryEntries().getLast().canonicalOrderId()).orElseThrow();
      assertThat(secondOrderState.accountId()).isEqualTo(SECOND_ACCOUNT_ID);
      assertThat(secondOrderState.clOrdId()).isEqualTo("C2");
      assertThat(secondOrderState.symbol()).isEqualTo("MSFT");
      assertThat(secondOrderState.side()).isEqualTo(OrderSide.SELL);
      assertThat(secondOrderState.quantity()).isEqualTo("20");
      assertThat(secondOrderState.currentOrdStatus()).isEqualTo('A');

      final ArgumentCaptor<Message> messageCaptor = ArgumentCaptor.forClass(Message.class);
      verify(sender, times(2)).send(any(SessionID.class), messageCaptor.capture());
      final Message secondPendingNew = messageCaptor.getAllValues().get(1);
      assertThat(
              FixMessageSnapshot.snapshot(
                  secondPendingNew, MsgType.FIELD, 37, 150, 39, 54, 151, 14, 6, 11, 55, 60))
          .isEqualTo(
              "35=8|37=O-C2|150=A|39=A|54=2|151=20|14=0|6=0|11=C2|55=MSFT|"
                  + "60=2024-03-27T08:09:10.123Z");
    }

    @DisplayName("Pending New ExecID uses the WAL recordId for traceability")
    @Test
    void pendingNewExecIdUsesWalRecordIdForTraceability() throws Exception {
      when(riskSubmissionClient.submitNewOrder(any(WalRecord.class)))
          .thenReturn(
              new RiskSubmissionResult(
                  "internal-order", RiskSubmissionResult.Outcome.ACCEPTED, "", ""));

      handler.handle(newNewOrder("C1", "AAPL", "10", "101.25"), SESSION);

      final WalRecord walRecord = QuickFixIngressTestFixture.records(walAppender).getFirst();
      assertUuidVersionSeven(walRecord.recordId());
      final ArgumentCaptor<Message> messageCaptor = ArgumentCaptor.forClass(Message.class);
      verify(sender).send(any(SessionID.class), messageCaptor.capture());

      assertThat(messageCaptor.getValue().getString(17)).isEqualTo("E-" + walRecord.recordId());
      assertThat(messageCaptor.getValue().getString(17)).doesNotMatch("E\\d+");
    }

    @DisplayName("all supported FIX order forms preserve typed intent at the Risk seam")
    @ParameterizedTest(name = "{0}")
    @MethodSource("supportedOrderForms")
    void supportedOrderFormsReachRiskWithUnchangedMeaning(OrderFormCase orderForm)
        throws Exception {
      when(riskSubmissionClient.submitNewOrder(any(WalRecord.class)))
          .thenReturn(
              new RiskSubmissionResult(
                  "internal-order", RiskSubmissionResult.Outcome.ACCEPTED, "", ""));

      final NewOrderSingle order = newNewOrder(orderForm.scenario(), "2330", "100", orderForm.price());
      order.setChar(OrdType.FIELD, orderForm.orderType());
      order.setChar(quickfix.field.TimeInForce.FIELD, orderForm.timeInForce());
      handler.handle(order, SESSION);

      final ArgumentCaptor<WalRecord> commandCaptor = ArgumentCaptor.forClass(WalRecord.class);
      verify(riskSubmissionClient).submitNewOrder(commandCaptor.capture());
      final WalRecord command = commandCaptor.getValue();
      assertThat(command.symbol()).isEqualTo("2330");
      assertThat(command.quantity()).isEqualTo("100");
      assertThat(command.orderType()).contains(orderForm.expectedOrderType());
      assertThat(command.tif()).contains(orderForm.expectedTimeInForce());
      if (orderForm.expectedOrderType() == OrderType.LIMIT) {
        assertThat(command.price()).isNotBlank();
      } else {
        assertThat(command.price()).isEmpty();
      }
      assertThat(QuickFixIngressTestFixture.records(walAppender))
          .singleElement()
          .satisfies(
              record -> {
                assertThat(record.orderType()).contains(orderForm.expectedOrderType());
                assertThat(record.tif()).contains(orderForm.expectedTimeInForce());
                assertThat(record.price()).isEqualTo(orderForm.price());
              });
    }

    private record OrderFormCase(
        String scenario,
        char orderType,
        char timeInForce,
        String price,
        OrderType expectedOrderType,
        TimeInForce expectedTimeInForce) {
      @Override
      public String toString() {
        return scenario;
      }
    }

    private static Stream<OrderFormCase> supportedOrderForms() {
      return Stream.of(
          new OrderFormCase("limit-rod", '2', '0', "101.25", OrderType.LIMIT, TimeInForce.ROD),
          new OrderFormCase("limit-ioc", '2', '3', "101.25", OrderType.LIMIT, TimeInForce.IOC),
          new OrderFormCase("limit-fok", '2', '4', "101.25", OrderType.LIMIT, TimeInForce.FOK),
          new OrderFormCase("market-rod", '1', '0', "", OrderType.MARKET, TimeInForce.ROD),
          new OrderFormCase("market-ioc", '1', '3', "", OrderType.MARKET, TimeInForce.IOC),
          new OrderFormCase("market-fok", '1', '4', "", OrderType.MARKET, TimeInForce.FOK));
    }

    @DisplayName("unsupported order type or time in force is rejected before WAL and Risk")
    @ParameterizedTest(name = "{0}")
    @MethodSource("unsupportedOrderForms")
    void unsupportedOrderFormsDoNotEnterDurableAdmission(
        String scenario, char orderType, char timeInForce) throws Exception {
      final NewOrderSingle order = newNewOrder(scenario, "2330", "100", "101.25");
      order.setChar(OrdType.FIELD, orderType);
      order.setChar(quickfix.field.TimeInForce.FIELD, timeInForce);

      handler.handle(order, SESSION);
      verify(sender).send(any(SessionID.class), any(Message.class));
      verifyNoInteractions(riskSubmissionClient);
      assertThat(QuickFixIngressTestFixture.records(walAppender)).isEmpty();
    }

    private static Stream<Arguments> unsupportedOrderForms() {
      return Stream.of(
          Arguments.of("unsupported-order-type", '3', '0'),
          Arguments.of("unsupported-time-in-force", '2', '1'));
    }
  }

  @Nested
  class CancelRoutingAndOwnership {
    private DurableIntentStore walAppender;
    private RiskSubmissionClient riskSubmissionClient;
    private FixSessionMessageSender sender;
    private OrderSessionRegistry registry;
    private InboundFixMessageHandler handler;

    @BeforeEach
    void setUp() {
      walAppender = openStore();
      riskSubmissionClient = mock(RiskSubmissionClient.class);
      when(riskSubmissionClient.submitNewOrder(any(WalRecord.class)))
          .thenReturn(
              new RiskSubmissionResult("accepted", RiskSubmissionResult.Outcome.ACCEPTED, "", ""));
      sender = mock(FixSessionMessageSender.class);
      registry = new OrderSessionRegistry();
      handler =
          QuickFixIngressTestFixture.composer(walAppender, riskSubmissionClient, sender)
              .registry(registry)
              .clock(FIXED_CLOCK)
              .build();
    }

    @AfterEach
    void tearDown() throws IOException {
      if (walAppender != null) {
        walAppender.close();
      }
    }

    @DisplayName("a different FIX session cannot cancel an owned order")
    @Test
    void crossSessionCancelIsRejectedBeforeWalAndRisk() throws Exception {
      final SessionID otherSession = new SessionID("FIX.4.4", "XTAI", "T123403");
      handler.handle(newNewOrder("C1", "AAPL", "10", "101.25"), SESSION);
      clearInvocations(riskSubmissionClient, sender);

      handler.handle(newCancelRequest("C1", "CXL-1", ACCOUNT_ID), otherSession);

      assertThat(QuickFixIngressTestFixture.records(walAppender)).hasSize(1);
      verifyNoInteractions(riskSubmissionClient);
      final ArgumentCaptor<Message> rejection = ArgumentCaptor.forClass(Message.class);
      verify(sender).send(eq(otherSession), rejection.capture());
      assertThat(rejection.getValue().getInt(102)).isEqualTo(1);
      assertThat(rejection.getValue().getString(58))
          .isEqualTo("UNKNOWN_ORDER: original order does not belong to FIX session");
      assertThat(
              registry.find(
                  otherSession, walAppender.recoveryEntries().getFirst().canonicalOrderId()))
          .isEmpty();
    }

    @DisplayName("a cancel for an unknown order is rejected despite caller routing fields")
    @Test
    void unknownOrderCancelIsRejectedBeforeWalAndRisk() throws Exception {
      final OrderCancelRequest cancel = newCancelRequest("C1", "CXL-1", ACCOUNT_ID);
      cancel.setString(Symbol.FIELD, "AAPL");
      cancel.setChar(Side.FIELD, '1');

      handler.handle(cancel, SESSION);

      assertThat(QuickFixIngressTestFixture.records(walAppender)).isEmpty();
      verifyNoInteractions(riskSubmissionClient);
      final ArgumentCaptor<Message> rejection = ArgumentCaptor.forClass(Message.class);
      verify(sender).send(eq(SESSION), rejection.capture());
      assertThat(rejection.getValue().getInt(102)).isEqualTo(1);
      assertThat(rejection.getValue().getString(58))
          .isEqualTo("UNKNOWN_ORDER: original order does not belong to FIX session");
    }

    @DisplayName("a cancel cannot replace the owning order account")
    @Test
    void mismatchedCancelAccountIsRejectedBeforeWalAndRisk() throws Exception {
      handler.handle(newNewOrder("C1", "AAPL", "10", "101.25"), SESSION);
      clearInvocations(riskSubmissionClient, sender);

      handler.handle(newCancelRequest("C1", "CXL-1", SECOND_ACCOUNT_ID), SESSION);

      assertThat(QuickFixIngressTestFixture.records(walAppender)).hasSize(1);
      verifyNoInteractions(riskSubmissionClient);
      final ArgumentCaptor<Message> rejection = ArgumentCaptor.forClass(Message.class);
      verify(sender).send(eq(SESSION), rejection.capture());
      assertThat(rejection.getValue().getString(58))
          .isEqualTo("INVALID_CANCEL: account_id does not match original order");
    }

    @DisplayName("a cancel cannot replace authoritative routing context")
    @ParameterizedTest(name = "{0}")
    @MethodSource("mismatchedCancelRoutingContexts")
    void mismatchedCancelRoutingContextIsRejectedBeforeWalAndRisk(
        String scenario, String symbol, Character side, String expectedReason) throws Exception {
      handler.handle(newNewOrder("C1", "AAPL", "10", "101.25"), SESSION);
      clearInvocations(riskSubmissionClient, sender);
      final OrderCancelRequest cancel = newCancelRequest("C1", "CXL-1", ACCOUNT_ID);
      if (symbol != null) {
        cancel.setString(Symbol.FIELD, symbol);
      }
      if (side != null) {
        cancel.setChar(Side.FIELD, side);
      }

      handler.handle(cancel, SESSION);

      assertThat(QuickFixIngressTestFixture.records(walAppender)).hasSize(1);
      verifyNoInteractions(riskSubmissionClient);
      final ArgumentCaptor<Message> rejection = ArgumentCaptor.forClass(Message.class);
      verify(sender).send(eq(SESSION), rejection.capture());
      assertThat(rejection.getValue().getString(58)).isEqualTo("INVALID_CANCEL: " + expectedReason);
    }

    private static Stream<Arguments> mismatchedCancelRoutingContexts() {
      return Stream.of(
          Arguments.of(
              "mismatched-cancel-symbol", "MSFT", null, "symbol does not match original order"),
          Arguments.of("mismatched-cancel-side", null, '2', "side does not match original order"));
    }

    @DisplayName("an owned cancel without optional account uses authoritative order context")
    @Test
    void ownedCancelWithoutAccountUsesAuthoritativeOrderContext() throws Exception {
      when(riskSubmissionClient.submitCancel(any(WalRecord.class), any()))
          .thenReturn(
              new RiskSubmissionResult("accepted", RiskSubmissionResult.Outcome.ACCEPTED, "", ""));
      handler.handle(newNewOrder("C1", "AAPL", "10", "101.25"), SESSION);
      final OrderCancelRequest cancel = newCancelRequest("C1", "CXL-1", ACCOUNT_ID);
      cancel.removeField(Account.FIELD);

      handler.handle(cancel, SESSION);

      final ArgumentCaptor<WalRecord> command = ArgumentCaptor.forClass(WalRecord.class);
      verify(riskSubmissionClient).submitCancel(command.capture(), any());
      assertThat(command.getValue().accountId()).isEqualTo(ACCOUNT_ID);
      assertThat(command.getValue().symbol()).isEqualTo("AAPL");
      assertThat(command.getValue().side()).contains(OrderSide.BUY);
      assertThat(QuickFixIngressTestFixture.records(walAppender)).hasSize(2);
    }
  }

  @Nested
  class IdempotencyAndReplay {
    @Test
    void equivalentDuplicateNewOrderHasOneDurableRiskOutcomeAndOnePendingResponse()
        throws Exception {
      final AdmissionGate gate = new AdmissionGate();
      gate.open();
      try (DurableIntentStore walAppender = openStore()) {
        final RiskSubmissionClient riskSubmissionClient = mock(RiskSubmissionClient.class);
        when(riskSubmissionClient.submitNewOrder(any(WalRecord.class)))
            .thenReturn(
                new RiskSubmissionResult(
                    "internal-order", RiskSubmissionResult.Outcome.ACCEPTED, "", ""));
        final FixSessionMessageSender sender = mock(FixSessionMessageSender.class);
        final InboundFixMessageHandler handler =
            QuickFixIngressTestFixture.composer(
                    walAppender, new RiskCommandSubmitter(riskSubmissionClient), sender)
                .clock(FIXED_CLOCK)
                .admissionGate(gate)
                .build();
        final NewOrderSingle order = newNewOrder("C1", "2330", "100", "101.25");

        handler.handle(order, SESSION);
        handler.handle(order, SESSION);
        gate.pauseNewOrders("RECOVERING");
        handler.handle(order, SESSION);
        gate.interruptMarket();
        handler.handle(order, SESSION);
        gate.closeDay();
        handler.handle(order, SESSION);

        verify(riskSubmissionClient, times(1)).submitNewOrder(any(WalRecord.class));
        verify(sender, times(1)).send(any(SessionID.class), any(Message.class));
        assertThat(QuickFixIngressTestFixture.records(walAppender)).hasSize(1);
        handler.handle(newNewOrder("C2", "2330", "100", "101.25"), SESSION);
        verify(riskSubmissionClient, times(1)).submitNewOrder(any(WalRecord.class));
        assertThat(QuickFixIngressTestFixture.records(walAppender)).hasSize(1);
        final var reports = ArgumentCaptor.forClass(Message.class);
        verify(sender, times(2)).send(eq(SESSION), reports.capture());
        assertThat(reports.getAllValues().getLast().getString(58)).contains("MARKET_CLOSED");
      }
    }

    @Test
    void rejectedResendAfterRestartPreservesOriginalDecisionAndReportIdentity() throws Exception {
      final RiskSubmissionClient risk = mock(RiskSubmissionClient.class);
      when(risk.submitNewOrder(any(WalRecord.class)))
          .thenReturn(
              new RiskSubmissionResult(
                  "internal-order",
                  RiskSubmissionResult.Outcome.REJECTED,
                  "LIMIT",
                  "insufficient limit"));
      final FixSessionMessageSender sender = mock(FixSessionMessageSender.class);
      final var registry = new OrderSessionRegistry();
      try (DurableIntentStore store = openStore()) {
        final var gate = new AdmissionGate(store::isAvailable);
        assertThat(gate.open()).isTrue();
        final var handler =
            QuickFixIngressTestFixture.composer(store, new RiskCommandSubmitter(risk), sender)
                .registry(registry)
                .clock(FIXED_CLOCK)
                .admissionGate(gate)
                .build();
        handler.handle(newNewOrder("C1", "2330", "100", "101.25"), SESSION);
        assertThat(registry.find(store.recoveryEntries().getFirst().canonicalOrderId())).isEmpty();
        assertThat(gate.state()).isEqualTo(AdmissionGate.State.OPEN);
        assertThat(gate.open()).isFalse();
      }
      try (DurableIntentStore reopened = openStore()) {
        final var handler =
            QuickFixIngressTestFixture.composer(reopened, new RiskCommandSubmitter(risk), sender)
                .clock(FIXED_CLOCK)
                .admissionGate(new AdmissionGate())
                .build();
        handler.handle(newNewOrder("C1", "2330", "100", "101.2500"), SESSION);
        assertThat(QuickFixIngressTestFixture.records(reopened)).hasSize(1);
      }
      verify(risk).submitNewOrder(any(WalRecord.class));
      final ArgumentCaptor<Message> reports = ArgumentCaptor.forClass(Message.class);
      verify(sender, times(2)).send(eq(SESSION), reports.capture());
      assertThat(reports.getAllValues().get(0).getString(17))
          .isEqualTo(reports.getAllValues().get(1).getString(17));
      assertThat(reports.getAllValues().get(1).getString(58))
          .isEqualTo("LIMIT: insufficient limit");
    }

    @Test
    void unknownResendAfterRestartDoesNotAllocateOrSubmitAgain() throws Exception {
      final var risk = mock(RiskSubmissionClient.class);
      when(risk.submitNewOrder(any(WalRecord.class)))
          .thenThrow(Status.UNAVAILABLE.asRuntimeException());
      final var sender = mock(FixSessionMessageSender.class);
      final var order = newNewOrder("C1", "2330", "100", "101.25");
      final String original;
      try (var store = openStore()) {
        final var handler =
            QuickFixIngressTestFixture.composer(store, risk, sender)
                .clock(FIXED_CLOCK)
                .build();
        handler.handle(order, SESSION);
        original = store.recoveryEntries().getFirst().record().recordId();
      }
      try (var store = openStore()) {
        final var handler =
            QuickFixIngressTestFixture.composer(store, new RiskCommandSubmitter(risk), sender)
                .clock(FIXED_CLOCK)
                .admissionGate(new AdmissionGate())
                .build();
        handler.handle(order, SESSION);
        assertThat(store.recoveryEntries())
            .singleElement()
            .satisfies(
                entry -> {
                  assertThat(entry.record().recordId()).isEqualTo(original);
                  assertThat(entry.state().name()).isEqualTo("UNKNOWN");
                });
      }
      verify(risk).submitNewOrder(any(WalRecord.class));
      verify(sender).send(eq(SESSION), any(Message.class));
    }

    @Test
    void newAndCancelShareBusinessKeyAndEquivalentCancelSubmitsOnce() throws Exception {
      final AdmissionGate gate = new AdmissionGate();
      gate.open();
      final var risk = mock(RiskSubmissionClient.class);
      when(risk.submitNewOrder(any(WalRecord.class)))
          .thenReturn(
              new RiskSubmissionResult("accepted", RiskSubmissionResult.Outcome.ACCEPTED, "", ""));
      when(risk.submitCancel(any(WalRecord.class), any()))
          .thenReturn(
              new RiskSubmissionResult("accepted", RiskSubmissionResult.Outcome.ACCEPTED, "", ""));
      final var sender = mock(FixSessionMessageSender.class);
      try (var store = openStore()) {
        final var handler =
            QuickFixIngressTestFixture.composer(store, new RiskCommandSubmitter(risk), sender)
                .clock(FIXED_CLOCK)
                .admissionGate(gate)
                .build();
        handler.handle(newNewOrder("C1", "2330", "100", "101.25"), SESSION);
        handler.handle(newNewOrder("C2", "2330", "100", "101.25"), SESSION);
        handler.handle(newCancelRequest("C1", "C2", ACCOUNT_ID), SESSION);
        final var cancel = newCancelRequest("C1", "CXL-1", ACCOUNT_ID);
        handler.handle(cancel, SESSION);
        handler.handle(cancel, SESSION);
        gate.interruptMarket();
        handler.handle(cancel, SESSION);
        gate.closeDay();
        handler.handle(cancel, SESSION);
        assertThat(store.recoveryEntries()).hasSize(3);
        final var sent = ArgumentCaptor.forClass(WalRecord.class);
        final var target = ArgumentCaptor.forClass(String.class);
        verify(risk).submitCancel(sent.capture(), target.capture());
        assertThat(sent.getValue().clOrdId()).isEqualTo("CXL-1");
        assertThat(target.getValue())
            .isEqualTo(store.recoveryEntries().getFirst().canonicalOrderId());
        final var reports = ArgumentCaptor.forClass(Message.class);
        verify(sender, times(3)).send(eq(SESSION), reports.capture());
        assertThat(reports.getAllValues().getLast().getString(58))
            .contains("DUPLICATE_CL_ORD_ID_CONFLICT");
        handler.handle(newCancelRequest("C1", "CXL-2", ACCOUNT_ID), SESSION);
        verify(risk).submitCancel(any(WalRecord.class), any());
        assertThat(store.recoveryEntries()).hasSize(3);
        final var allReports = ArgumentCaptor.forClass(Message.class);
        verify(sender, times(4)).send(eq(SESSION), allReports.capture());
        assertThat(allReports.getAllValues().getLast().getChar(39)).isEqualTo('A');
        assertThat(allReports.getAllValues().getLast().getString(58)).contains("MARKET_CLOSED");
        handler.handle(newCancelRequest("C1", "C2", ACCOUNT_ID), SESSION);
        verify(risk).submitCancel(any(WalRecord.class), any());
        assertThat(store.recoveryEntries()).hasSize(3);
        final var conflictReports = ArgumentCaptor.forClass(Message.class);
        verify(sender, times(5)).send(eq(SESSION), conflictReports.capture());
        assertThat(conflictReports.getAllValues().getLast().getChar(39)).isEqualTo('A');
        assertThat(conflictReports.getAllValues().getLast().getString(58))
            .contains("DUPLICATE_CL_ORD_ID_CONFLICT");
      }
    }
  }

  @Nested
  class WalAndPostgresFailures {
    @Test
    void localInsertFailurePreventsRiskAndAnyReceipt() throws Exception {
      final var risk = mock(RiskSubmissionClient.class);
      final var sender = mock(FixSessionMessageSender.class);
      try (var store = openStore()) {
        database
            .migrator()
            .execute(
                """
                CREATE FUNCTION quickfix_gateway.fail_claim() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN RAISE EXCEPTION 'forced commit failure'; END;
                $$
                """);
        database
            .migrator()
            .execute(
                """
                CREATE CONSTRAINT TRIGGER fail_claim AFTER INSERT ON quickfix_gateway.fix_command_intents
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
                EXECUTE FUNCTION quickfix_gateway.fail_claim()
                """);
        final var handler =
            QuickFixIngressTestFixture.composer(store, risk, sender)
                .clock(FIXED_CLOCK)
                .build();
        assertThatThrownBy(
                () -> handler.handle(newNewOrder("C1", "2330", "100", "101.25"), SESSION))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("Could not claim");
        verifyNoInteractions(risk, sender);
      }
      try (var reopened = openStore()) {
        assertThat(reopened.recoveryEntries()).isEmpty();
      }
    }

    @Test
    void localOutcomeFailureFencesIngressUntilReconciliation() throws Exception {
      final var day = LocalDate.of(2024, 3, 27);
      final var risk = mock(RiskSubmissionClient.class);
      when(risk.submitNewOrder(any(WalRecord.class)))
          .thenAnswer(
              call ->
                  new RiskSubmissionResult(
                      call.<WalRecord>getArgument(0).recordId(),
                      RiskSubmissionResult.Outcome.ACCEPTED,
                      "",
                      ""));
      final var sender = mock(FixSessionMessageSender.class);
      try (var store = database.open(day, VenueMic.XTAI)) {
        database
            .migrator()
            .execute(
                """
                REVOKE UPDATE (state, reason_code, reason_text)
                ON quickfix_gateway.fix_command_intents FROM quickfix_gateway_runtime
                """);
        final var gate = new AdmissionGate(store::isAvailable);
        assertThat(gate.open()).isTrue();
        final var handler =
            QuickFixIngressTestFixture.composer(store, new RiskCommandSubmitter(risk), sender)
                .clock(FIXED_CLOCK)
                .admissionGate(gate)
                .build();
        handler.handle(newNewOrder("C1", "2330", "100", "101.25"), SESSION);
        assertThat(gate.state()).isEqualTo(AdmissionGate.State.MARKET_INTERRUPTED);
        assertThat(gate.open()).isFalse();
        assertThatThrownBy(
                () -> handler.handle(newNewOrder("C2", "2330", "100", "101.25"), SESSION))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("unavailable");
        assertThatThrownBy(() -> store.findOriginal(SESSION, "C1"))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("unavailable");
        assertThatThrownBy(
                () -> handler.handle(newCancelRequest("C1", "CXL-1", ACCOUNT_ID), SESSION))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("unavailable");
        verify(risk, never()).submitCancel(any(WalRecord.class), any());
      }
      final var submitted = ArgumentCaptor.forClass(WalRecord.class);
      verify(risk).submitNewOrder(submitted.capture());
      final var report = ArgumentCaptor.forClass(Message.class);
      verify(sender).send(eq(SESSION), report.capture());
      assertThat(report.getValue().getString(17))
          .isEqualTo("E-" + submitted.getValue().recordId());
      database
          .migrator()
          .execute(
              """
              GRANT UPDATE (state, reason_code, reason_text)
              ON quickfix_gateway.fix_command_intents TO quickfix_gateway_runtime
              """);
      try (var reopened = database.open(day, VenueMic.XTAI)) {
        final var original = reopened.recoveryEntries().getFirst();
        assertThat(original.state()).isEqualTo(WalRecoveryState.UNKNOWN);
        assertThat(original.record().recordId()).isEqualTo(submitted.getValue().recordId());
        assertThat(reopened.recoveryEntries()).hasSize(1);
        final var reconciliation = mock(RiskReconciliationClient.class);
        when(reconciliation.lookupOutcome(original.record().recordId()))
            .thenReturn(
                new RiskReconciliationResult(
                    original.record().recordId(),
                    RiskReconciliationResult.Outcome.ACCEPTED,
                    original.canonicalOrderId(),
                    "",
                    ""));
        final var registry = new OrderSessionRegistry();
        assertThat(
                new DurableIntentReplayService(
                        reopened, new RiskCommandSubmitter(risk), reconciliation, registry)
                    .replayAll())
            .isEqualTo(1);
        assertThat(reopened.recoveryEntries().getFirst().state())
            .isEqualTo(WalRecoveryState.ACCEPTED);
        assertThat(registry.find(SESSION, original.canonicalOrderId())).isPresent();
        verify(risk).submitNewOrder(any(WalRecord.class));
      }
    }

    @Test
    void postgresOutageRequiresFreshOwnerReconciliationAndExplicitOpen() throws Exception {
      final var day = LocalDate.of(2026, 8, 11);
      final var risk = mock(RiskSubmissionClient.class);
      final var sender = mock(FixSessionMessageSender.class);
      final var clock = mock(Clock.class);
      final var start = Instant.parse("2026-08-11T01:00:00Z");
      when(clock.instant()).thenReturn(start);
      final var original = interruptRuntimeConnection(day, risk, sender, clock);
      clearInvocations(risk);

      try (var reopened = database.open(day, VenueMic.XTAI)) {
        assertThat(reopened.recoveryEntries()).hasSize(2);
        assertThat(reopened.recoveryEntries().getLast()).isEqualTo(original);
        final var gate = new AdmissionGate(reopened::isAvailable);
        final var registry = new OrderSessionRegistry();
        final var reconciliation = mock(RiskReconciliationClient.class);
        final String commandId = original.record().recordId();
        when(reconciliation.lookupOutcome(commandId))
            .thenReturn(
                new RiskReconciliationResult(
                    commandId, RiskReconciliationResult.Outcome.NOT_FOUND, "", "", ""));
        final var recovery =
            new DurableIntentReplayService(
                reopened, new RiskCommandSubmitter(risk), reconciliation, registry);
        assertThat(recovery.replayAll()).isEqualTo(2);
        final var controller =
            new GatewayOperationalController(
                new GatewayAdmissionAutomation(
                    gate,
                    new OperationalPolicy(
                        new OperationalPolicy.AdmissionThresholds(
                            3,
                            Duration.ofSeconds(5),
                            Duration.ofSeconds(30),
                            Duration.ofSeconds(120))),
                    ignored -> {},
                    clock),
                new TradingSystemStatusEvaluator(
                    MatchingTopologyProfile.FIVE_PARTITIONS,
                    Duration.ofSeconds(5),
                    Duration.ofSeconds(30),
                    Duration.ofSeconds(120)),
                new JdbcOperationAuditStore(database.runtime()),
                recovery);
        assertThat(controller.open("operator", "before fresh observations").accepted()).isFalse();
        for (int index = 1; index <= 3; index++) {
          final Instant now = start.plusSeconds(index);
          when(clock.instant()).thenReturn(now);
          controller.report(TradingSystemStatusFixtures.readyObservation(now));
        }
        assertThat(gate.state()).isEqualTo(AdmissionGate.State.PRE_OPEN);
        final var handler =
            QuickFixIngressTestFixture.composer(reopened, new RiskCommandSubmitter(risk), sender)
                .registry(registry)
                .clock(clock)
                .admissionGate(gate)
                .build();
        handler.handle(newNewOrder("C3", "2330", "100", "101.25"), SESSION);
        handler.handle(newCancelRequest("C1", "CXL-1", ACCOUNT_ID), SESSION);
        assertThat(reopened.recoveryEntries()).hasSize(2);
        assertThat(reopened.recoveryEntries().getLast()).isEqualTo(original);
        verifyNoInteractions(risk);

        doAnswer(
                call -> {
                  final WalRecord command = call.getArgument(0);
                  final String canonicalOrderId = command.recordId();
                  assertThat(gate.state()).isEqualTo(AdmissionGate.State.OPEN);
                  assertThat(command.recordId()).isEqualTo(commandId);
                  assertThat(canonicalOrderId).isEqualTo(original.canonicalOrderId());
                  assertThat(
                          database
                              .migrator()
                              .queryForList(
                                  """
                                  SELECT gate_state FROM quickfix_gateway.gateway_operation_audit
                                  WHERE operation = 'OPEN' AND outcome = 'ACCEPTED'
                                    AND actor = 'operator'
                                  """,
                                  String.class))
                      .containsExactlyInAnyOrder("PRE_OPEN", "OPEN");
                  return new RiskSubmissionResult(
                      canonicalOrderId, RiskSubmissionResult.Outcome.ACCEPTED, "", "");
                })
            .when(risk)
            .submitNewOrder(any(WalRecord.class));
        assertThat(controller.open("operator", "verified recovery").accepted()).isTrue();
        assertThat(gate.state()).isEqualTo(AdmissionGate.State.OPEN);
        verify(risk).submitNewOrder(any(WalRecord.class));
        verifyNoMoreInteractions(risk);
        verify(reconciliation, times(3)).lookupOutcome(commandId);
        assertThat(reopened.recoveryEntries()).hasSize(2);
        assertThat(reopened.recoveryEntries().getLast())
            .satisfies(
                entry -> {
                  assertThat(entry.record()).isEqualTo(original.record());
                  assertThat(entry.canonicalOrderId()).isEqualTo(original.canonicalOrderId());
                  assertThat(entry.state()).isEqualTo(WalRecoveryState.ACCEPTED);
                });
      }
    }

    private DurableIntentStore.Entry interruptRuntimeConnection(
        LocalDate day,
        RiskSubmissionClient risk,
        FixSessionMessageSender sender,
        Clock clock)
        throws Exception {
      when(risk.submitNewOrder(any(WalRecord.class)))
          .thenAnswer(
              call -> {
                final WalRecord command = call.getArgument(0);
                if ("C2".equals(command.clOrdId())) {
                  throw Status.UNAVAILABLE.asRuntimeException();
                }
                return new RiskSubmissionResult(
                    command.recordId(), RiskSubmissionResult.Outcome.ACCEPTED, "", "");
              });
      try (var store = database.open(day, VenueMic.XTAI)) {
        final var gate = new AdmissionGate(store::isAvailable);
        assertThat(gate.open()).isTrue();
        final var handler =
            QuickFixIngressTestFixture.composer(store, new RiskCommandSubmitter(risk), sender)
                .clock(clock)
                .admissionGate(gate)
                .build();
        handler.handle(newNewOrder("C1", "2330", "100", "101.25"), SESSION);
        handler.handle(newNewOrder("C2", "2330", "100", "101.25"), SESSION);
        final var entries = store.recoveryEntries();
        assertThat(entries).hasSize(2);
        assertThat(entries.getFirst().state()).isEqualTo(WalRecoveryState.ACCEPTED);
        final var original = entries.getLast();
        assertThat(original.state()).isEqualTo(WalRecoveryState.UNKNOWN);
        database.allowRuntimeConnections(false);
        try {
          assertThatThrownBy(
                  () -> handler.handle(newNewOrder("C3", "2330", "100", "101.25"), SESSION))
              .isInstanceOf(IllegalStateException.class)
              .hasMessageContaining("Could not claim");
          assertThat(gate.state()).isEqualTo(AdmissionGate.State.MARKET_INTERRUPTED);
          assertThatThrownBy(
                  () -> handler.handle(newCancelRequest("C1", "CXL-1", ACCOUNT_ID), SESSION))
              .isInstanceOf(IllegalStateException.class)
              .hasMessageContaining("unavailable");
          verify(risk, times(2)).submitNewOrder(any(WalRecord.class));
          verifyNoMoreInteractions(risk);
        } finally {
          database.allowRuntimeConnections(true);
        }
        assertThat(gate.open()).isFalse();
        return original;
      }
    }
  }

  @Nested
  class AdmissionPauseAndInterrupts {
    private DurableIntentStore walAppender;
    private RiskSubmissionClient riskSubmissionClient;
    private FixSessionMessageSender sender;

    @BeforeEach
    void setUp() {
      walAppender = openStore();
      riskSubmissionClient = mock(RiskSubmissionClient.class);
      sender = mock(FixSessionMessageSender.class);
    }

    @AfterEach
    void tearDown() throws IOException {
      if (walAppender != null) {
        walAppender.close();
      }
    }

    @Test
    void interruptedCancellationIsRejectedBeforeWalAndRisk() throws Exception {
      final AdmissionGate admissionGate = new AdmissionGate();
      admissionGate.interruptMarket();
      final InboundFixMessageHandler handler =
          QuickFixIngressTestFixture.composer(
                  walAppender, new RiskCommandSubmitter(riskSubmissionClient), sender)
              .clock(FIXED_CLOCK)
              .admissionGate(admissionGate)
              .build();

      handler.handle(newCancelRequest("C1", "CXL-1", ACCOUNT_ID), SESSION);

      verify(sender).send(any(SessionID.class), any(Message.class));
      verifyNoInteractions(riskSubmissionClient);
      assertThat(QuickFixIngressTestFixture.records(walAppender)).isEmpty();
    }

    @Test
    void newOrderPauseStillAdmitsCancellationToWalAndRisk() throws Exception {
      final AdmissionGate admissionGate = new AdmissionGate();
      admissionGate.open();
      when(riskSubmissionClient.submitNewOrder(any(WalRecord.class)))
          .thenReturn(
              new RiskSubmissionResult("accepted", RiskSubmissionResult.Outcome.ACCEPTED, "", ""));
      when(riskSubmissionClient.submitCancel(any(WalRecord.class), any()))
          .thenReturn(
              new RiskSubmissionResult("accepted", RiskSubmissionResult.Outcome.ACCEPTED, "", ""));
      final InboundFixMessageHandler handler =
          QuickFixIngressTestFixture.composer(
                  walAppender, new RiskCommandSubmitter(riskSubmissionClient), sender)
              .clock(FIXED_CLOCK)
              .admissionGate(admissionGate)
              .build();

      handler.handle(newNewOrder("C1", "2330", "100", "101.25"), SESSION);
      admissionGate.pauseNewOrders("MATCHING_PARTITION_RECOVERING");
      handler.handle(newCancelRequest("C1", "CXL-1", ACCOUNT_ID), SESSION);

      verify(riskSubmissionClient).submitCancel(any(WalRecord.class), any());
      assertThat(QuickFixIngressTestFixture.records(walAppender)).hasSize(2);
    }

    @DisplayName("risk transport failures expose only a client-safe system error")
    @Test
    void submitFailureUsesClientSafeSystemErrorText() throws Exception {
      when(riskSubmissionClient.submitNewOrder(any(WalRecord.class)))
          .thenThrow(Status.RESOURCE_EXHAUSTED.asRuntimeException());
      final InboundFixMessageHandler handler =
          QuickFixIngressTestFixture.composer(walAppender, riskSubmissionClient, sender)
              .clock(FIXED_CLOCK)
              .build();

      handler.handle(newNewOrder("C1", "AAPL", "10", "101.25"), SESSION);

      final ArgumentCaptor<Message> messageCaptor = ArgumentCaptor.forClass(Message.class);
      verify(sender).send(any(SessionID.class), messageCaptor.capture());
      final Message response = messageCaptor.getValue();
      assertThat(response.getChar(150)).isEqualTo('A');
      assertThat(response.getChar(39)).isEqualTo('A');
      assertThat(response.getString(58))
          .isEqualTo(
              "SYSTEM_ERROR: order outcome is pending confirmation; no client action is required");
      assertThat(response.getString(58))
          .doesNotContain("RISK_UNAVAILABLE", "RESOURCE_EXHAUSTED", "risk-service");
    }
  }

  @Nested
  class PreWalValidationRejections {
    private DurableIntentStore walAppender;
    private RiskSubmissionClient riskSubmissionClient;
    private FixSessionMessageSender sender;
    private InboundFixMessageHandler handler;

    @BeforeEach
    void setUp() {
      walAppender = openStore();
      riskSubmissionClient = mock(RiskSubmissionClient.class);
      sender = mock(FixSessionMessageSender.class);
      handler =
          QuickFixIngressTestFixture.composer(walAppender, riskSubmissionClient, sender)
              .clock(FIXED_CLOCK)
              .build();
    }

    @AfterEach
    void tearDown() throws IOException {
      if (walAppender != null) {
        walAppender.close();
      }
    }

    @DisplayName("an invalid new order is rejected before WAL append")
    @Test
    void negativeQuantityIsRejected() throws Exception {
      handler.handle(newNewOrder("C1", "AAPL", "-1", "101.25"), SESSION);

      assertRejectedBeforeWal("INVALID_NEW_ORDER: quantity must be positive");
    }

    @DisplayName("an invalid account id is rejected before WAL append")
    @Test
    void invalidAccountIdIsRejected() throws Exception {
      final NewOrderSingle order = newNewOrder("C1", "AAPL", "10", "101.25");
      order.setString(Account.FIELD, "ACC-1");
      handler.handle(order, SESSION);

      assertRejectedBeforeWal("INVALID_NEW_ORDER: account_id must be a UUID");
    }

    @DisplayName("a missing new-order field is rejected before WAL append")
    @Test
    void missingNewOrderFieldIsRejected() throws Exception {
      final NewOrderSingle order = newNewOrder("C1", "AAPL", "10", "101.25");
      order.removeField(Symbol.FIELD);

      handler.handle(order, SESSION);

      assertRejectedBeforeWal("INVALID_NEW_ORDER: required FIX field is missing");
    }

    @DisplayName("an invalid new-order side is rejected before WAL append")
    @Test
    void invalidNewOrderSideIsRejected() throws Exception {
      final NewOrderSingle order = newNewOrder("C1", "AAPL", "10", "101.25");
      order.setChar(Side.FIELD, 'X');
      handler.handle(order, SESSION);

      assertRejectedBeforeWal("INVALID_NEW_ORDER: side must be specified");
    }

    @DisplayName("a cancel without an original client order id is rejected before WAL append")
    @Test
    void cancelWithoutOriginalClientOrderIdIsRejected() throws Exception {
      final OrderCancelRequest cancel = newCancelRequest("C1", "CXL-1", ACCOUNT_ID);
      cancel.removeField(OrigClOrdID.FIELD);
      handler.handle(cancel, SESSION);

      assertRejectedBeforeWal("MISSING_ORIG_CL_ORD_ID: orig_cl_ord_id must not be blank");
    }

    @DisplayName("oversized new-order client identity is rejected before WAL append")
    @Test
    void oversizedNewOrderIdentityIsRejected() throws Exception {
      handler.handle(newNewOrder(oversizedIdentity("C"), "AAPL", "10", "101.25"), SESSION);

      assertRejectedBeforeWal("OVERSIZED_CL_ORD_ID: cl_ord_id must be <= 64 characters");
    }

    @DisplayName("oversized cancel original client order id is rejected before WAL append")
    @Test
    void oversizedCancelIdentityIsRejected() throws Exception {
      handler.handle(newCancelRequest(oversizedIdentity("ORIG-"), "CXL-1", ACCOUNT_ID), SESSION);

      assertRejectedBeforeWal("OVERSIZED_ORIG_CL_ORD_ID: orig_cl_ord_id must be <= 64 characters");
    }

    @DisplayName("oversized inbound sender comp id is rejected before WAL append")
    @Test
    void oversizedSessionIdentityIsRejected() throws Exception {
      handler.handle(
          newNewOrder("C1", "AAPL", "10", "101.25"),
          new SessionID("FIX.4.4", "XTAI", oversizedIdentity("T123401")));

      assertRejectedBeforeWal("OVERSIZED_SENDER_COMP_ID: sender_comp_id must be <= 64 characters");
    }

    @DisplayName("unsupported application messages are rejected by the inbound dispatcher")
    @Test
    void unsupportedApplicationMessageDoesNotEnterEitherDurablePath() {
      final Message unsupported = new Message();
      unsupported.getHeader().setString(MsgType.FIELD, "X");

      assertThatThrownBy(() -> handler.handle(unsupported, SESSION))
          .isInstanceOf(UnsupportedMessageType.class);
      assertThat(QuickFixIngressTestFixture.records(walAppender)).isEmpty();
      verifyNoInteractions(riskSubmissionClient, sender);
    }

    private void assertRejectedBeforeWal(String expectedText) throws Exception {
      assertThat(QuickFixIngressTestFixture.records(walAppender)).isEmpty();
      verifyNoInteractions(riskSubmissionClient);
      final ArgumentCaptor<Message> messageCaptor = ArgumentCaptor.forClass(Message.class);
      verify(sender).send(any(SessionID.class), messageCaptor.capture());
      assertThat(messageCaptor.getValue().getString(58)).isEqualTo(expectedText);
    }
  }

  private NewOrderSingle newNewOrder(
      String clientOrderId, String symbol, String quantity, String price) {
    final NewOrderSingle order = new NewOrderSingle();
    order.getHeader().setString(50, "1234");
    order.setString(ClOrdID.FIELD, clientOrderId);
    order.setString(Symbol.FIELD, symbol);
    order.setChar(Side.FIELD, '1');
    order.setString(OrderQty.FIELD, quantity);
    order.setChar(OrdType.FIELD, '2');
    if (!price.isEmpty()) {
      order.setString(Price.FIELD, price);
    }
    order.setChar(quickfix.field.TimeInForce.FIELD, '0');
    order.setChar(HandlInst.FIELD, '1');
    order.setString(TransactTime.FIELD, "20240327-08:09:10.123");
    order.setString(Account.FIELD, ACCOUNT_ID);
    return order;
  }

  private OrderCancelRequest newCancelRequest(
      String originalClientOrderId, String cancelClientOrderId, String account) {
    final OrderCancelRequest cancel = new OrderCancelRequest();
    cancel.getHeader().setString(50, "1234");
    cancel.setString(OrigClOrdID.FIELD, originalClientOrderId);
    cancel.setString(ClOrdID.FIELD, cancelClientOrderId);
    cancel.setString(Account.FIELD, account);
    cancel.setString(TransactTime.FIELD, "20240327-08:09:10.123");
    return cancel;
  }

  private void assertUuidVersionSeven(String rawUuid) {
    assertThat(UUID.fromString(rawUuid).version()).isEqualTo(7);
  }

  private String oversizedIdentity(String prefix) {
    return prefix + "X".repeat(65);
  }
}
