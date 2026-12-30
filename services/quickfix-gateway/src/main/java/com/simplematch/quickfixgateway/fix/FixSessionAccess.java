package com.simplematch.quickfixgateway.fix;

import com.simplematch.contracts.v2.V2Identifiers;
import com.simplematch.quickfixgateway.wal.DurableIntentStore;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import quickfix.FieldNotFound;
import quickfix.IncorrectTagValue;
import quickfix.Message;
import quickfix.RejectLogon;
import quickfix.SessionID;
import quickfix.field.Account;
import quickfix.field.MsgType;
import quickfix.field.OrigClOrdID;
import quickfix.field.Password;
import quickfix.field.SenderSubID;
import quickfix.field.Username;
import quickfix.fix44.NewOrderSingle;
import quickfix.fix44.OrderCancelRequest;

/** Authenticates complete FIX sessions and authorizes orders against an atomic in-memory policy. */
public final class FixSessionAccess {
  private static final Logger LOGGER = LoggerFactory.getLogger(FixSessionAccess.class);
  private final DurableIntentStore intentStore;
  private final Object sessionLock = new Object();
  private final Map<SessionID, FixCounterparty> pending = new HashMap<>();
  private final Map<SessionID, FixCounterparty> authenticated = new HashMap<>();
  private final AtomicReference<Snapshot> snapshot;

  /**
   * Creates a deny-by-default policy from immutable provisioned counterparties.
   *
   * @param counterparties explicitly authorized peers; an empty list denies every Logon
   * @param clients provisioned Client ownership facts
   * @param intentStore original-order authority shared with durable cancellation handling
   * @throws IllegalArgumentException when ownership or session policies conflict
   */
  public FixSessionAccess(
      List<FixCounterparty> counterparties,
      List<FixClient> clients,
      DurableIntentStore intentStore) {
    this.intentStore = Objects.requireNonNull(intentStore);
    this.snapshot = new AtomicReference<>(buildSnapshot(counterparties, clients));
  }

  /**
   * Atomically replaces the active in-memory policy snapshot and evicts revoked sessions.
   *
   * @throws IllegalArgumentException if the replacement snapshot violates ownership invariants
   */
  public void reload(List<FixCounterparty> counterparties, List<FixClient> clients) {
    final Snapshot next = buildSnapshot(counterparties, clients);
    synchronized (sessionLock) {
      snapshot.set(next);
      pending
          .entrySet()
          .removeIf(entry -> !retainsSession(next, entry.getKey(), entry.getValue()));
      authenticated
          .entrySet()
          .removeIf(entry -> !retainsSession(next, entry.getKey(), entry.getValue()));
    }
  }

  private static boolean retainsSession(
      Snapshot next, SessionID sessionId, FixCounterparty active) {
    final FixCounterparty updated = next.counterparties().get(sessionId);
    return updated != null && updated.clientId().equals(active.clientId());
  }

  private static Snapshot buildSnapshot(
      List<FixCounterparty> counterparties, List<FixClient> clients) {
    final Map<String, FixClient> ownership = new HashMap<>();
    final var brokers = new HashSet<String>();
    final var accounts = new HashSet<String>();
    for (FixClient client : clients) {
      if (ownership.putIfAbsent(client.clientId(), client) != null
          || !client.brokerCodes().stream().allMatch(brokers::add)
          || !client.accountIds().stream().allMatch(accounts::add)) {
        throw new IllegalArgumentException("Conflicting FIX Client ownership");
      }
    }
    final Map<SessionID, FixCounterparty> policies = new HashMap<>();
    for (FixCounterparty counterparty : counterparties) {
      final FixClient client = ownership.get(counterparty.clientId());
      if (client == null || !client.brokerCodes().contains(counterparty.brokerCode())) {
        throw new IllegalArgumentException("FIX session has no consistent Client ownership");
      }
      if (policies.putIfAbsent(counterparty.sessionId(), counterparty) != null) {
        throw new IllegalArgumentException("duplicate FIX counterparty session");
      }
    }
    return new Snapshot(Map.copyOf(policies), Map.copyOf(ownership));
  }

  void authenticate(Message logon, SessionID sessionId) throws FieldNotFound, RejectLogon {
    final FixCounterparty counterparty = snapshot.get().counterparties().get(sessionId);
    final String username = FixInboundFieldValues.optionalString(logon, Username.FIELD);
    final String password = FixInboundFieldValues.optionalString(logon, Password.FIELD);
    synchronized (sessionLock) {
      pending.remove(sessionId);
      authenticated.remove(sessionId);
      if (counterparty == null || !counterparty.authenticates(username, password)) {
        LOGGER.warn(
            "Gateway rejected FIX Logon because authentication failed. session={}", sessionId);
        throw new RejectLogon("FIX authentication failed");
      }
      pending.put(sessionId, counterparty);
    }
  }

  boolean logon(SessionID sessionId) {
    synchronized (sessionLock) {
      final FixCounterparty counterparty = pending.remove(sessionId);
      if (counterparty == null) {
        return false;
      }
      authenticated.put(sessionId, counterparty);
      return true;
    }
  }

  /** Checks authenticated Client ownership in memory before the durable admission boundary. */
  void authorize(Message message, SessionID sessionId) throws FieldNotFound, IncorrectTagValue {
    final FixCounterparty counterparty;
    synchronized (sessionLock) {
      counterparty = authenticated.get(sessionId);
    }
    if (counterparty == null) {
      LOGGER.warn(
          "Gateway rejected a FIX application message from an unauthenticated session. session={}",
          sessionId);
      throw new IncorrectTagValue(MsgType.FIELD, "FIX authentication required");
    }
    final FixClient client = snapshot.get().clients().get(counterparty.clientId());
    if (client == null) {
      throw new IncorrectTagValue(MsgType.FIELD, "FIX authentication required");
    }
    final String msgType = message.getHeader().getString(MsgType.FIELD);
    if (!NewOrderSingle.MSGTYPE.equals(msgType) && !OrderCancelRequest.MSGTYPE.equals(msgType)) {
      return;
    }
    final String broker =
        FixInboundFieldValues.optionalString(message.getHeader(), SenderSubID.FIELD);
    if (!client.brokerCodes().contains(broker)) {
      throw new IncorrectTagValue(SenderSubID.FIELD, "FIX broker is not owned by Client");
    }
    final String rawAccountId = accountIdFor(message, sessionId);
    if (rawAccountId.isBlank()) {
      // Existing validators render missing Account as an ExecutionReport or CancelReject.
      return;
    }
    final String accountId;
    try {
      accountId = V2Identifiers.AccountId.parse(rawAccountId).value().toString();
    } catch (IllegalArgumentException failure) {
      // Existing validators render malformed Account as an ExecutionReport or CancelReject.
      return;
    }
    if (!client.accountIds().contains(accountId)) {
      LOGGER.warn(
          "Gateway rejected a FIX message because its account is not authorized. session={}",
          sessionId);
      throw new IncorrectTagValue(Account.FIELD, "FIX account is not authorized");
    }
  }

  /** Resolves cancellations from session-owned state so an omitted Account cannot bypass policy. */
  private String accountIdFor(Message message, SessionID sessionId) throws FieldNotFound {
    final String msgType = message.getHeader().getString(MsgType.FIELD);
    if (NewOrderSingle.MSGTYPE.equals(msgType)) {
      return FixInboundFieldValues.optionalString(message, Account.FIELD);
    }
    if (OrderCancelRequest.MSGTYPE.equals(msgType)) {
      final String originalId = FixInboundFieldValues.optionalString(message, OrigClOrdID.FIELD);
      if (!originalId.isBlank()) {
        return intentStore
            .findOriginal(sessionId, originalId)
            .map(entry -> entry.record().accountId())
            .orElse("");
      }
    }
    // Existing handlers own malformed, unknown-order, and unsupported-message rejection semantics.
    return "";
  }

  void logout(SessionID sessionId) {
    synchronized (sessionLock) {
      pending.remove(sessionId);
      authenticated.remove(sessionId);
    }
  }

  private record Snapshot(
      Map<SessionID, FixCounterparty> counterparties, Map<String, FixClient> clients) {}
}
