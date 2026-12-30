package com.simplematch.quickfixgateway.fix;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

/**
 * Applies the explicit trading-day admission policy to FIX new orders and cancellations.
 *
 * <p>The gate deliberately owns only ingress permissions. The operational controller decides when
 * the system is safe to transition it; this type never depends on Kubernetes, Kafka, or component
 * status representations.
 *
 * <p>Its focused methods all update or query the one atomic gate state. Splitting the transition,
 * permission, and protocol-rejection helpers would make one state-machine boundary less explicit.
 */
public final class AdmissionGate {
  /** Trading-day states with distinct new-order and cancellation permissions. */
  public enum State {
    /** The gateway has started but an operator has not opened the market. */
    PRE_OPEN,
    /** New orders and cancellations may enter the durable path. */
    OPEN,
    /** New orders are paused while cancellation requests remain available. */
    NEW_ORDERS_PAUSED,
    /** An integrity violation requires both new orders and cancellations to stop. */
    MARKET_INTERRUPTED,
    /** The trading day has ended and cannot be reopened by this process. */
    CLOSED
  }

  private final AtomicReference<GateState> gateState =
      new AtomicReference<>(new GateState(State.PRE_OPEN, AdmissionReasons.MARKET_PRE_OPEN,
          0L));
  private final BooleanSupplier durableStoreAvailable;

  /** Creates the gate with its durable ingress availability prerequisite. */
  public AdmissionGate(BooleanSupplier durableStoreAvailable) {
    this.durableStoreAvailable = Objects.requireNonNull(durableStoreAvailable);
  }

  /** Creates an independent gate for domain policy evaluation. */
  public AdmissionGate() {
    this(() -> true);
  }

  /** Captures the exact permission epoch; a later restrictive transition invalidates it. */
  public GateState snapshot() {
    final GateState current = gateState.get();
    if (!durableStoreAvailable.getAsBoolean()
        && current.state() != State.MARKET_INTERRUPTED
        && current.state() != State.CLOSED) {
      interruptMarket();
      return gateState.get();
    }
    return current;
  }

  /** Returns the current trading-day gate state. */
  public State state() {
    return snapshot().state();
  }

  /** Returns the reason associated with the current gate state. */
  public String reason() {
    return snapshot().reason();
  }

  /**
   * Attempts a new OPEN transition using the current permission epoch.
   *
   * @return {@code true} only when this call publishes a new OPEN permission
   */
  public boolean open() {
    return open(snapshot());
  }

  /** Publishes OPEN only if the reconciled permission epoch is still current. */
  public boolean open(GateState expected) {
    return canOpen(expected)
        && gateState.compareAndSet(expected,
            new GateState(State.OPEN, AdmissionReasons.MARKET_OPEN, expected.epoch() + 1));
  }

  /** Checks that the same closed permission epoch is eligible for publication. */
  public boolean canOpen(GateState expected) {
    final GateState current = snapshot();
    return durableStoreAvailable.getAsBoolean() && expected.equals(current)
        && expected.state() != State.CLOSED && expected.state() != State.OPEN;
  }

  /**
   * Stops new orders while retaining the cancellation path during an active trading day.
   *
   * <p>Pre-open, interrupted, and closed states are stricter and are therefore not weakened by a
   * pause request.
   *
   * @param reason stable operational reason for the pause
   */
  public void pauseNewOrders(String reason) {
    final String requiredReason = Objects.requireNonNull(reason, "reason must not be null");
    if (requiredReason.isBlank()) {
      throw new IllegalArgumentException("reason must not be blank");
    }
    gateState.updateAndGet(
        current ->
            current.state() == State.OPEN || current.state() == State.NEW_ORDERS_PAUSED
                    ? new GateState(State.NEW_ORDERS_PAUSED, requiredReason, current.epoch() + 1)
                : current);
  }

  /** Marks the market as interrupted and stops both durable ingress paths. */
  public void interruptMarket() {
    gateState.updateAndGet(
        current ->
            current.state() == State.CLOSED || current.state() == State.MARKET_INTERRUPTED
                ? current
                : new GateState(
                    State.MARKET_INTERRUPTED, AdmissionReasons.MARKET_INTERRUPTED,
                    current.epoch() + 1));
  }

  /** Closes the current trading day permanently for this gateway process. */
  public void closeDay() {
    gateState.updateAndGet(current -> new GateState(State.CLOSED,
        AdmissionReasons.MARKET_CLOSED, current.epoch() + 1));
  }

  /** Returns the stable protocol rejection for a new order while the gate is closed. */
  FixInboundValidationFailure newOrderFailure() {
    return AdmissionRejections.forNewOrder(state());
  }

  /** Returns the stable protocol rejection for a cancellation while the gate is closed. */
  FixInboundValidationFailure cancelFailure() {
    return AdmissionRejections.forCancellation(state());
  }

  /** Returns whether a new order may enter WAL and Risk admission. */
  boolean allowsNewOrders() {
    return state() == State.OPEN;
  }

  /** Returns whether a cancellation may enter WAL and Risk admission. */
  boolean allowsCancellations() {
    final State current = state();
    return current == State.OPEN || current == State.NEW_ORDERS_PAUSED;
  }

  /** Immutable permission epoch used only to detect concurrent restrictive transitions. */
  public record GateState(State state, String reason, long epoch) {}
}
