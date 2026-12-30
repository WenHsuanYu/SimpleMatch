package com.simplematch.riskservice.admission;

import com.simplematch.riskservice.outbox.OutboxRepository;
import java.util.Objects;

/** Publishes terminal accepted Admission journal entries to the transactional Risk outbox. */
public final class AdmissionOutboxPublisher {
  private final OutboxRepository outbox;
  private final AdmissionOutboxFactory factory;

  /** Creates a publisher pairing an outbox repository with its command encoder. */
  public AdmissionOutboxPublisher(OutboxRepository outbox, AdmissionOutboxFactory factory) {
    this.outbox = Objects.requireNonNull(outbox, "outbox");
    this.factory = Objects.requireNonNull(factory, "factory");
  }

  /** Inserts the matching command outbox record when the terminal admission was accepted. */
  public void publishIfAccepted(AdmissionJournalEntry terminal) {
    factory.create(terminal).ifPresent(outbox::insert);
  }
}
