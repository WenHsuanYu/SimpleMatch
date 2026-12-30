package com.simplematch.accountservice.reservation;

import com.simplematch.accountservice.authority.AccountAuthorityReader;
import com.simplematch.accountservice.matching.MatchingEventCommand;
import com.simplematch.accountservice.matching.MatchingEventHandler;
import com.simplematch.accountservice.matching.MatchingEventOutcome;
import com.simplematch.accountservice.store.JdbcMatchingEventInbox;
import com.simplematch.config.delivery.KafkaMatchingReadCursor.ReadPosition;
import java.time.Clock;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Applies translated final Matching Event effects in one Account Authority transaction. */
@Service
public class MatchingEventService
    implements MatchingEventHandler {
  private final JdbcMatchingEventInbox inbox;
  private final MatchingExecutionHandler matchingExecutionHandler;
  private final Clock clock;

  /** Creates the sole verified final-event mutation boundary. */
  @Autowired
  public MatchingEventService(
      JdbcMatchingEventInbox inbox,
      AccountAuthorityReader reader,
      ReservationService reservationService,
      Clock clock) {
    this(inbox,
        new MatchingAccountEffectService(reader, reservationService), clock);
  }

  MatchingEventService(
      JdbcMatchingEventInbox inbox,
      MatchingExecutionHandler matchingExecutionHandler,
      Clock clock) {
    this.inbox = inbox;
    this.matchingExecutionHandler = matchingExecutionHandler;
    this.clock = clock;
  }

  /** Persists one externally verified ordered Kafka record in the Account transaction. */
  @Override
  @Transactional(timeoutString = "${simplematch.account-service.transaction-timeout-seconds:8}")
  public MatchingEventOutcome applyVerified(
      MatchingEventCommand command, ReadPosition position) {
    final long now = clock.millis();
    final var outcome = applyEffects(command, now);
    inbox.recordVerifiedProgress(
        position, command.eventId().bytes(), now,
        outcome == MatchingEventOutcome.DUPLICATE);
    return outcome;
  }

  private MatchingEventOutcome applyEffects(
      MatchingEventCommand command, long now) {
    if (!inbox.claim(
        command.eventId().bytes(),
        command.payloadFingerprint().bytes(),
        now)) {
      return MatchingEventOutcome.DUPLICATE;
    }
    for (MatchingAccountEffect effect : command.effects()) {
      matchingExecutionHandler.apply(effect);
    }
    return MatchingEventOutcome.APPLIED;
  }
}
