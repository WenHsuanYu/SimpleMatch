package com.simplematch.quickfixgateway.wal;

import com.simplematch.quickfixgateway.domain.OrderSide;
import com.simplematch.quickfixgateway.domain.OrderType;
import com.simplematch.quickfixgateway.domain.TimeInForce;
import java.util.Objects;
import java.util.Optional;

/** Represents one semantic, gateway-local durable inbound FIX command. */
public record WalRecord(
    WalMetadata metadata,
    FixSessionIdentity session,
    WalOrderReference orderReference,
    WalCommand command) {
  /** Requires all semantic WAL components. */
  public WalRecord {
    Objects.requireNonNull(metadata, "metadata");
    Objects.requireNonNull(session, "session");
    Objects.requireNonNull(orderReference, "orderReference");
    Objects.requireNonNull(command, "command");
    if (command instanceof WalCommand.NewOrder && !orderReference.origClOrdId().isEmpty()) {
      throw new IllegalArgumentException("new order must not have orig_cl_ord_id");
    }
    if (command instanceof WalCommand.Cancel && orderReference.origClOrdId().isEmpty()) {
      throw new IllegalArgumentException("cancel must have orig_cl_ord_id");
    }
  }

  /** Returns the durable record identity. */
  public String recordId() {
    return metadata.recordId();
  }

  /** Returns the persistence timestamp. */
  public long createdAtUnixMs() {
    return metadata.createdAtUnixMs();
  }

  /** Returns the gateway source identity. */
  public String sourceService() {
    return metadata.sourceService();
  }

  /** Returns the FIX sender CompID. */
  public String senderCompId() {
    return session.senderCompId();
  }

  /** Returns the FIX target CompID. */
  public String targetCompId() {
    return session.targetCompId();
  }

  /** Returns the durable FIX-facing order identity. */
  public String orderId() {
    return orderReference.orderId();
  }

  /** Returns the current client order identity. */
  public String clOrdId() {
    return orderReference.clOrdId();
  }

  /** Returns the original client order identity for a cancellation. */
  public String origClOrdId() {
    return orderReference.origClOrdId();
  }

  /** Returns the canonical account identity. */
  public String accountId() {
    return orderReference.accountId();
  }

  /** Returns the original order broker/branch code from FIX Tag 50. */
  public String brokerCode() {
    return orderReference.brokerCode();
  }

  /** Returns the instrument symbol carried by this command. */
  public String symbol() {
    return switch (command) {
      case WalCommand.NewOrder newOrder -> newOrder.terms().symbol();
      case WalCommand.Cancel cancel -> cancel.symbol();
    };
  }

  /** Returns the side carried by this command, if present. */
  public Optional<OrderSide> side() {
    return switch (command) {
      case WalCommand.NewOrder newOrder -> Optional.of(newOrder.terms().side());
      case WalCommand.Cancel cancel -> cancel.side();
    };
  }

  /** Returns the new-order quantity or the cancellation placeholder. */
  public String quantity() {
    return command instanceof WalCommand.NewOrder newOrder ? newOrder.terms().quantity() : "";
  }

  /** Returns the new-order price or the cancellation placeholder. */
  public String price() {
    return command instanceof WalCommand.NewOrder newOrder ? newOrder.terms().price() : "";
  }

  /** Returns the new-order type, or empty for a cancellation. */
  public Optional<OrderType> orderType() {
    return command instanceof WalCommand.NewOrder newOrder
        ? Optional.of(newOrder.terms().orderType())
        : Optional.empty();
  }

  /** Returns the new-order time-in-force, or empty for a cancellation. */
  public Optional<TimeInForce> tif() {
    return command instanceof WalCommand.NewOrder newOrder
        ? Optional.of(newOrder.terms().tif())
        : Optional.empty();
  }
}
