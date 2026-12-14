package com.simplematch.accountservice.matching;

import com.simplematch.accountservice.reservation.AccountMatchingExecutionHandler;
import com.simplematch.accountservice.reservation.MatchingAccountEffect;
import com.simplematch.accountservice.store.JdbcFinalMatchingEventAccountInbox;
import com.simplematch.config.delivery.KafkaMatchingReadCursor.ReadPosition;
import java.time.Clock;
import java.util.Objects;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Applies translated final Matching Event effects in one Account Authority transaction. */
@Service
public class FinalMatchingEventAccountApplicationService
    implements FinalMatchingEventAccountHandler {
  private static final int TRANSACTION_TIMEOUT_SECONDS = 8;

  private final JdbcFinalMatchingEventAccountInbox inbox;
  private final AccountMatchingExecutionHandler matchingExecutionHandler;
  private final Clock clock;

  /** Creates the final-event transaction with Account-owned application collaborators. */
  public FinalMatchingEventAccountApplicationService(
      JdbcFinalMatchingEventAccountInbox inbox,
      AccountMatchingExecutionHandler matchingExecutionHandler,
      Clock clock) {
    this.inbox = inbox;
    this.matchingExecutionHandler = matchingExecutionHandler;
    this.clock = clock;
  }

  /** Applies exact-event inbox evidence, authority effects, and progress atomically. */
  @Override
  @Transactional(timeout = TRANSACTION_TIMEOUT_SECONDS)
  public FinalMatchingEventAccountOutcome apply(
      FinalMatchingEventAccountCommand command, int kafkaPartition, long kafkaOffset) {
    final long now = clock.millis();
    final var outcome = applyEffects(command, now);
    if (outcome == FinalMatchingEventAccountOutcome.DUPLICATE) {
      inbox.recordRawDuplicateProgress(kafkaPartition, kafkaOffset, now);
    } else {
      inbox.recordProgress(kafkaPartition, kafkaOffset, now);
    }
    return outcome;
  }

  /** Persists one externally verified ordered Kafka record in the Account transaction. */
  @Override
  @Transactional(timeout = TRANSACTION_TIMEOUT_SECONDS)
  public FinalMatchingEventAccountOutcome applyVerified(
      FinalMatchingEventAccountCommand command, ReadPosition position) {
    Objects.requireNonNull(position, "verified Kafka position");
    final long now = clock.millis();
    final var outcome = applyEffects(command, now);
    inbox.recordVerifiedProgress(
        position, command.eventId().bytes(), now,
        outcome == FinalMatchingEventAccountOutcome.DUPLICATE);
    return outcome;
  }

  private FinalMatchingEventAccountOutcome applyEffects(
      FinalMatchingEventAccountCommand command, long now) {
    final FinalMatchingEventAccountCommand finalCommand =
        Objects.requireNonNull(command, "command");
    if (!inbox.claim(
        finalCommand.eventId().bytes(),
        finalCommand.payloadFingerprint().bytes(),
        now)) {
      return FinalMatchingEventAccountOutcome.DUPLICATE;
    }
    for (MatchingAccountEffect effect : finalCommand.effects()) {
      matchingExecutionHandler.apply(effect);
    }
    return FinalMatchingEventAccountOutcome.APPLIED;
  }
}
