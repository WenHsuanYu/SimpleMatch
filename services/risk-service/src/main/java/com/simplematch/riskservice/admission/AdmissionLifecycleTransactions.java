package com.simplematch.riskservice.admission;

import com.simplematch.marketreference.MatchingTopologyProfile;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.transaction.support.TransactionTemplate;

/** Owns the bounded local transactions for pending and terminal Admission state. */
public final class AdmissionLifecycleTransactions {
  /** Coordinates transaction-scoped session closure gating for concurrent order admissions. */
  public interface SessionAdmissionGate {
    /** Acquires the shared session gate lock inside the active admission transaction. */
    void acquireSharedLock();

    /** Returns whether the active trading session already has durable Close Barriers. */
    boolean isSessionClosed();
  }

  private final AdmissionJournalRepository journal;
  private final AdmissionOutboxPublisher outbox;
  private final RoutingPolicyResolver routingPolicyResolver;
  private final MatchingTopologyProfile topologyProfile;
  private final Clock clock;
  private final TransactionTemplate transactionTemplate;
  private final SessionAdmissionGate sessionGate;

  private AdmissionLifecycleTransactions(Builder builder) {
    this.journal = builder.journal;
    this.outbox = builder.outbox;
    this.routingPolicyResolver = builder.routingPolicyResolver;
    this.topologyProfile = builder.topologyProfile;
    this.clock = builder.clock;
    this.transactionTemplate = builder.transactionTemplate;
    this.sessionGate = Objects.requireNonNull(builder.sessionGate, "sessionGate");
  }

  /** Starts a builder with all mandatory admission persistence and routing collaborators. */
  public static Builder builder(
      AdmissionJournalRepository journal,
      AdmissionOutboxPublisher outbox,
      RoutingPolicyResolver routingPolicyResolver,
      TransactionTemplate transactionTemplate) {
    return new Builder(journal, outbox, routingPolicyResolver, transactionTemplate);
  }

  /** Builder allowing optional clock and topology overrides over required collaborators. */
  public static final class Builder {
    private final AdmissionJournalRepository journal;
    private final AdmissionOutboxPublisher outbox;
    private final RoutingPolicyResolver routingPolicyResolver;
    private final TransactionTemplate transactionTemplate;
    private Clock clock = Clock.systemUTC();
    private MatchingTopologyProfile topologyProfile;
    private SessionAdmissionGate sessionGate;

    private Builder(
        AdmissionJournalRepository journal,
        AdmissionOutboxPublisher outbox,
        RoutingPolicyResolver routingPolicyResolver,
        TransactionTemplate transactionTemplate) {
      this.journal = Objects.requireNonNull(journal, "journal");
      this.outbox = Objects.requireNonNull(outbox, "outbox");
      this.routingPolicyResolver =
          Objects.requireNonNull(routingPolicyResolver, "routingPolicyResolver");
      this.transactionTemplate =
          Objects.requireNonNull(transactionTemplate, "transactionTemplate");
      this.topologyProfile = routingPolicyResolver.topologyProfile();
    }

    /** Configures the deterministic clock for journal and event timestamps. */
    public Builder clock(Clock clock) {
      this.clock = Objects.requireNonNull(clock, "clock");
      return this;
    }

    /** Overrides the approved Matching topology profile checked before persistence. */
    public Builder topologyProfile(MatchingTopologyProfile topologyProfile) {
      this.topologyProfile = Objects.requireNonNull(topologyProfile, "topologyProfile");
      return this;
    }

    /** Configures the authoritative trading-session gate serializing admissions against close. */
    public Builder sessionGate(SessionAdmissionGate sessionGate) {
      this.sessionGate = Objects.requireNonNull(sessionGate, "sessionGate");
      return this;
    }

    /** Builds the configured admission transaction coordinator. */
    public AdmissionLifecycleTransactions build() {
      return new AdmissionLifecycleTransactions(this);
    }
  }

  /** Persists one pending Admission in one bounded local transaction. */
  public AdmissionResult beginAdmission(AdmissionCommand command) {
    return transactionTemplate.execute(status -> beginAdmissionInTransaction(command));
  }

  /**
   * Finalizes the journal and terminal event atomically.
   *
   * <p>If another transaction completes the same command first, returns its durable terminal
   * outcome. A missing or still-pending journal row remains a concurrency failure.
   */
  public AdmissionResult finalizeAdmission(UUID commandId, ReservationOutcome reservation) {
    try {
      return transactionTemplate.execute(
          status -> finalizeAdmissionInTransaction(commandId, reservation));
    } catch (OptimisticLockingFailureException conflict) {
      // A concurrent finalizer can commit the terminal state before this stale CAS.
      // Read after the failed transaction rolls back. Do not repeat remote reservation work.
      return journal.findByCommandId(commandId)
          .filter(entry -> entry.lifecycle().state() != AdmissionState.PENDING)
          .map(AdmissionResult::from)
          .orElseThrow(() -> conflict);
    }
  }

  /** Returns the durable Admission outcome currently visible for one command identity. */
  public Optional<AdmissionResult> findAdmission(UUID commandId) {
    return journal.findByCommandId(commandId).map(AdmissionResult::from);
  }

  /** Returns one bounded batch of pending admissions older than {@code age}. */
  public List<AdmissionJournalEntry> findPendingOlderThan(Duration age, int batchSize) {
    return journal.findPendingBefore(Instant.now(clock).minus(age), batchSize);
  }

  /** Applies pending idempotency and conflict rules inside the local transaction. */
  private AdmissionResult beginAdmissionInTransaction(AdmissionCommand command) {
    sessionGate.acquireSharedLock();
    final Optional<AdmissionResult> existing = findEquivalentAdmission(command);
    if (existing.isPresent()) {
      return existing.get();
    }
    if (sessionGate.isSessionClosed()) {
      throw new TradingSessionClosedException();
    }
    final AdmissionDeliveryRoute route =
        routingPolicyResolver.resolve(command, clock.instant())
            .requirePersistableFor(command.order().tradingDay(), topologyProfile);
    final AdmissionJournalEntry pending =
        AdmissionJournalEntry.pending(command, route, clock.millis());
    if (journal.insert(pending)) {
      return result(pending);
    }
    return findEquivalentAdmission(command).orElseThrow(AdmissionConflictException::new);
  }

  /** Returns a persisted equivalent command or rejects a conflicting command/FIX identity. */
  private Optional<AdmissionResult> findEquivalentAdmission(AdmissionCommand command) {
    return journal
        .findByCommandId(command.identity().commandId().value())
        .or(() -> journal.findByBusinessKey(command))
        .map(
            existing -> {
              if (!existing.matches(command)) {
                throw new AdmissionConflictException();
              }
              return result(existing);
            });
  }

  /** Applies the terminal lifecycle and journal/outbox atomicity inside the local transaction. */
  private AdmissionResult finalizeAdmissionInTransaction(
      UUID commandId, ReservationOutcome reservation) {
    final AdmissionJournalEntry current =
        journal
            .findByCommandId(commandId)
            .orElseThrow(() -> new IllegalArgumentException("pending admission not found"));
    if (current.lifecycle().state() != AdmissionState.PENDING) {
      return result(current);
    }
    final long now = clock.millis();
    final AdmissionJournalEntry terminal = current.finalizeWith(reservation, now);
    journal.update(terminal, current.lifecycle().version());
    outbox.publishIfAccepted(terminal);
    return result(terminal);
  }

  private AdmissionResult result(AdmissionJournalEntry entry) {
    return AdmissionResult.from(entry);
  }
}
