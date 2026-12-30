package com.simplematch.quickfixgateway.fix;

import com.simplematch.quickfixgateway.wal.WalRecord;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import quickfix.SessionID;

/**
 * Tracks the session context needed to render asynchronous matching executions.
 *
 * <p>The durable canonical order identity is the only lookup key. The FIX-facing OrderID is
 * retained in the order snapshot for wire rendering.
 */
public final class OrderSessionRegistry {
  private final ConcurrentHashMap<String, OrderSessionState> statesByCanonicalOrderId =
      new ConcurrentHashMap<>();

  private final Set<String> initialResponsesInFlight = ConcurrentHashMap.newKeySet();

  /** Publishes routing context while deferring asynchronous delivery until the initial reply. */
  void beginInitialResponse(String canonicalOrderId, SessionID sessionId, WalRecord record) {
    initialResponsesInFlight.add(canonicalOrderId);
    try {
      restoreAcceptedOrder(canonicalOrderId, sessionId, record);
    } catch (RuntimeException failure) {
      initialResponsesInFlight.remove(canonicalOrderId);
      throw failure;
    }
  }

  /** Releases deferred delivery after the initial reply path completes successfully. */
  void completeInitialResponse(String canonicalOrderId) {
    initialResponsesInFlight.remove(canonicalOrderId);
  }

  boolean initialResponseInFlight(String canonicalOrderId) {
    return initialResponsesInFlight.contains(canonicalOrderId);
  }

  /** Registers a newly admitted order with the originating FIX session. */
  public void registerAcceptedOrder(
      String canonicalOrderId, SessionID sessionId, WalRecord walRecord, char ordStatus) {
    Objects.requireNonNull(sessionId, "sessionId");
    Objects.requireNonNull(walRecord, "walRecord");
    statesByCanonicalOrderId.put(
        canonicalOrderId,
        new OrderSessionState(
            sessionId,
            walRecord.accountId(),
            FixOrderSnapshot.from(walRecord),
            ordStatus));
  }

  /** Restores missing context without overwriting a live delivery lifecycle. */
  public void restoreAcceptedOrder(String canonicalOrderId, SessionID sessionId, WalRecord record) {
    statesByCanonicalOrderId.putIfAbsent(canonicalOrderId, new OrderSessionState(
        sessionId, record.accountId(), FixOrderSnapshot.from(record),
        'A'));
  }

  /** Removes a rejected order's provisional route without disturbing another session owner. */
  public void removeRejectedOrder(String canonicalOrderId, SessionID sessionId) {
    Objects.requireNonNull(sessionId, "sessionId");
    statesByCanonicalOrderId.computeIfPresent(
        canonicalOrderId,
        (ignored, state) -> state.sessionId().equals(sessionId) ? null : state);
  }

  /** Finds a canonical order only when owned by the supplied FIX session. */
  public Optional<OrderSessionState> find(SessionID sessionId, String canonicalOrderId) {
    Objects.requireNonNull(sessionId, "sessionId");
    return find(canonicalOrderId).filter(state -> state.sessionId().equals(sessionId));
  }

  /** Finds session state by canonical order identity. */
  public Optional<OrderSessionState> find(String canonicalOrderId) {
    return Optional.ofNullable(statesByCanonicalOrderId.get(canonicalOrderId));
  }

  /**
   * Records a final Matching Event lifecycle transition after its durable FIX intent was sent.
   *
   * <p>The registry is only an ingress-session cache; the delivery ledger remains the restart-safe
   * authority. Updating the cache keeps later cancel acknowledgement status aligned with the last
   * client-visible report.
   */
  public void recordFinalOrderStatus(String canonicalOrderId, char orderStatus) {
    statesByCanonicalOrderId.computeIfPresent(
        canonicalOrderId, (ignored, state) -> state.withCurrentOrdStatus(orderStatus));
  }
}
