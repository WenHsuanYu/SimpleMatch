package com.simplematch.quickfixgateway.fix;

import com.simplematch.quickfixgateway.domain.OrderSide;
import com.simplematch.quickfixgateway.domain.OrderType;
import com.simplematch.quickfixgateway.domain.TimeInForce;
import com.simplematch.quickfixgateway.risk.RiskCommandSubmitter;
import com.simplematch.quickfixgateway.risk.RiskSubmissionClient;
import com.simplematch.quickfixgateway.wal.DurableIntentStore;
import com.simplematch.quickfixgateway.wal.FixSessionIdentity;
import com.simplematch.quickfixgateway.wal.WalCommand;
import com.simplematch.quickfixgateway.wal.WalMetadata;
import com.simplematch.quickfixgateway.wal.WalOrderReference;
import com.simplematch.quickfixgateway.wal.WalOrderTerms;
import com.simplematch.quickfixgateway.wal.WalRecord;
import java.time.Clock;
import java.util.List;
import java.util.Objects;
import java.util.function.Predicate;
import quickfix.Message;
import quickfix.SessionID;

/** Composes the same concrete ingress modules used by the Spring configuration in tests. */
public final class QuickFixIngressTestFixture {
  private QuickFixIngressTestFixture() {}

  /** Starts a builder for the inbound dispatcher using a raw Risk submission client. */
  static Composer composer(
      DurableIntentStore walAppender,
      RiskSubmissionClient riskSubmissionClient,
      FixSessionMessageSender sender) {
    return composer(walAppender, new RiskCommandSubmitter(riskSubmissionClient), sender);
  }

  /** Starts a builder for the inbound dispatcher using an explicit Risk command submitter. */
  static Composer composer(
      DurableIntentStore walAppender,
      RiskCommandSubmitter riskCommandSubmitter,
      FixSessionMessageSender sender) {
    return new Composer(walAppender, riskCommandSubmitter, sender);
  }

  /** Fluent composer for concrete ingress handlers in tests. */
  static final class Composer {
    private final DurableIntentStore walAppender;
    private final RiskCommandSubmitter riskCommandSubmitter;
    private final FixSessionMessageSender sender;
    private OrderSessionRegistry registry = new OrderSessionRegistry();
    private FixMessageMapper mapper = new FixMessageMapper();
    private Clock clock = Clock.systemUTC();
    private AdmissionGate admissionGate;
    private Predicate<Message> staleResendDetector = message -> false;

    private Composer(
        DurableIntentStore walAppender,
        RiskCommandSubmitter riskCommandSubmitter,
        FixSessionMessageSender sender) {
      this.walAppender = Objects.requireNonNull(walAppender, "walAppender");
      this.riskCommandSubmitter =
          Objects.requireNonNull(riskCommandSubmitter, "riskCommandSubmitter");
      this.sender = Objects.requireNonNull(sender, "sender");
    }

    Composer registry(OrderSessionRegistry registry) {
      this.registry = Objects.requireNonNull(registry, "registry");
      return this;
    }

    Composer mapper(FixMessageMapper mapper) {
      this.mapper = Objects.requireNonNull(mapper, "mapper");
      return this;
    }

    Composer clock(Clock clock) {
      this.clock = Objects.requireNonNull(clock, "clock");
      return this;
    }

    Composer admissionGate(AdmissionGate admissionGate) {
      this.admissionGate = Objects.requireNonNull(admissionGate, "admissionGate");
      return this;
    }

    Composer staleResendDetector(Predicate<Message> staleResendDetector) {
      this.staleResendDetector =
          Objects.requireNonNull(staleResendDetector, "staleResendDetector");
      return this;
    }

    InboundFixMessageHandler build() {
      AdmissionGate gate = admissionGate;
      if (gate == null) {
        gate = new AdmissionGate();
        gate.open();
      }
      final RiskSubmissionResponder riskSubmissionResponder =
          new RiskSubmissionResponder(riskCommandSubmitter, sender, mapper, walAppender);
      return new InboundFixMessageHandler(
          new NewOrderFixMessageHandler(
              new NewOrderCommandPreparer(clock, staleResendDetector),
              new NewOrderDurableAdmission(
                  walAppender,
                  riskSubmissionResponder,
                  new AcceptedNewOrderResponder(sender, mapper),
                  registry),
              new NewOrderRejectionResponder(sender, mapper),
              gate),
          CancelOrderFixMessageHandler.builder(
                  walAppender, registry, riskSubmissionResponder, gate)
              .clock(clock)
              .staleResendDetector(staleResendDetector)
              .build());
    }
  }

  static List<WalRecord> records(DurableIntentStore store) {
    return store.recoveryEntries().stream().map(DurableIntentStore.Entry::record).toList();
  }

  /** Immutable accepted-order attributes registered into a test session registry. */
  public record AcceptedOrder(
      String canonicalOrderId,
      String clientOrderId,
      String accountId,
      String symbol,
      String quantity) {}

  /** Registers an accepted buy order in the registry without leaking Protobuf enums to callers. */
  public static void registerBuyOrder(
      OrderSessionRegistry registry, SessionID sessionId, AcceptedOrder order) {
    registerAcceptedOrder(registry, sessionId, OrderSide.BUY, order);
  }

  /** Registers an accepted sell order in the registry without leaking Protobuf enums to callers. */
  public static void registerSellOrder(
      OrderSessionRegistry registry, SessionID sessionId, AcceptedOrder order) {
    registerAcceptedOrder(registry, sessionId, OrderSide.SELL, order);
  }

  private static void registerAcceptedOrder(
      OrderSessionRegistry registry, SessionID sessionId, OrderSide side, AcceptedOrder order) {
    final WalRecord record = new WalRecord(
        new WalMetadata("0198a001-0000-7000-8000-000000000001", 1L, "quickfix-gateway"),
        new FixSessionIdentity(
            /* senderCompId= */ sessionId.getTargetCompID(),
            /* targetCompId= */ sessionId.getSenderCompID(),
            sessionId.toString()),
        new WalOrderReference(
            "O-" + order.clientOrderId(),
            order.clientOrderId(),
            "",
            order.accountId(),
            "1234"),
        new WalCommand.NewOrder(
            new WalOrderTerms(
                order.symbol(), side, order.quantity(), "100",
                OrderType.LIMIT, TimeInForce.ROD)));
    registry.registerAcceptedOrder(order.canonicalOrderId(), sessionId, record, 'A');
  }
}
