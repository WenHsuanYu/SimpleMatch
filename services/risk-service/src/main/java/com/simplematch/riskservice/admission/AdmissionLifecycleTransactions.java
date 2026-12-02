package com.simplematch.riskservice.admission;

import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.riskservice.outbox.OutboxRepository;
import java.time.Clock;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.transaction.support.TransactionTemplate;

/** Owns the bounded local transactions for pending and terminal Admission state. */
public final class AdmissionLifecycleTransactions {
  private final AdmissionJournalRepository journal;
  private final OutboxRepository outbox;
  private final AdmissionOutboxFactory events;
  private final AdmissionRoutingPolicyResolver routingPolicyResolver;
  private final MatchingTopologyProfile topologyProfile;
  private final Clock clock;
  private final TransactionTemplate transactionTemplate;

  /**
   * Creates the application module over the journal, outbox, event, clock, and transaction seams.
   *
   * @param journal durable Admission journal adapter
   * @param outbox durable Admission outbox adapter
   * @param events terminal Admission event factory
   * @param routingPolicyResolver startup-loaded daily artifact route selector
   * @param clock source of journal and event timestamps
   * @param transactionTemplate bounded local transaction template
   */
  public AdmissionLifecycleTransactions(
      AdmissionJournalRepository journal,
      OutboxRepository outbox,
      AdmissionOutboxFactory events,
      AdmissionRoutingPolicyResolver routingPolicyResolver,
      Clock clock,
      TransactionTemplate transactionTemplate) {
    this(journal, outbox, events, routingPolicyResolver, clock, transactionTemplate,
        MatchingTopologyProfile.STANDARD_15_150);
  }

  /**
   * Creates admission transactions for the explicitly selected, artifact-verified topology.
   *
   * @param journal durable Admission journal adapter
   * @param outbox durable Admission outbox adapter
   * @param events terminal Admission event factory
   * @param routingPolicyResolver startup-loaded daily artifact route selector
   * @param clock source of journal and event timestamps
   * @param transactionTemplate bounded local transaction template
   * @param topologyProfile approved Matching fleet dimensions
   */
  public AdmissionLifecycleTransactions(
      AdmissionJournalRepository journal,
      OutboxRepository outbox,
      AdmissionOutboxFactory events,
      AdmissionRoutingPolicyResolver routingPolicyResolver,
      Clock clock,
      TransactionTemplate transactionTemplate,
      MatchingTopologyProfile topologyProfile) {
    this.journal = Objects.requireNonNull(journal, "journal");
    this.outbox = Objects.requireNonNull(outbox, "outbox");
    this.events = Objects.requireNonNull(events, "events");
    this.routingPolicyResolver =
        Objects.requireNonNull(routingPolicyResolver, "routingPolicyResolver");
    this.topologyProfile = Objects.requireNonNull(topologyProfile, "topologyProfile");
    this.clock = Objects.requireNonNull(clock, "clock");
    this.transactionTemplate = Objects.requireNonNull(transactionTemplate, "transactionTemplate");
  }

  /** Persists one pending Admission in one bounded local transaction. */
  public AdmissionResult beginAdmission(AdmissionCommand command) {
    Objects.requireNonNull(command, "command");
    return requireResult(
        transactionTemplate.execute(status -> beginAdmissionInTransaction(command)),
        "begin admission");
  }

  /**
   * Finalizes the journal and terminal event atomically.
   *
   * <p>If another transaction completes the same command first, returns its durable terminal
   * outcome. A missing or still-pending journal row remains a concurrency failure.
   */
  public AdmissionResult finalizeAdmission(UUID commandId, ReservationOutcome reservation) {
    Objects.requireNonNull(commandId, "commandId");
    try {
      return requireResult(
          transactionTemplate.execute(
              status -> finalizeAdmissionInTransaction(commandId, reservation)),
          "finalize admission");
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
    Objects.requireNonNull(commandId, "commandId");
    return journal.findByCommandId(commandId).map(AdmissionResult::from);
  }

  /** Applies pending idempotency and conflict rules inside the local transaction. */
  private AdmissionResult beginAdmissionInTransaction(AdmissionCommand command) {
    final Optional<AdmissionResult> existing = findEquivalentAdmission(command);
    if (existing.isPresent()) {
      return existing.get();
    }
    final AdmissionDeliveryRoute route =
        Objects.requireNonNull(routingPolicyResolver.resolve(command, clock.instant()), "route")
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
    events.create(terminal).ifPresent(outbox::insert);
    return result(terminal);
  }

  private static AdmissionResult requireResult(AdmissionResult result, String operation) {
    if (result == null) {
      throw new IllegalStateException(operation + " transaction returned null");
    }
    return result;
  }

  private AdmissionResult result(AdmissionJournalEntry entry) {
    return AdmissionResult.from(entry);
  }
}
