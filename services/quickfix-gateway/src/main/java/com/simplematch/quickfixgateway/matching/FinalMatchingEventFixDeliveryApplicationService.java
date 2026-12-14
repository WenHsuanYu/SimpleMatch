package com.simplematch.quickfixgateway.matching;

import com.simplematch.config.delivery.KafkaMatchingReadCursor.ReadPosition;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.quickfixgateway.fix.FinalFixDeliveryIntent;
import com.simplematch.quickfixgateway.store.JdbcFinalFixDeliveryStore;
import java.time.Clock;
import java.util.List;
import java.util.Objects;
import org.springframework.transaction.annotation.Transactional;

/** Owns the Gateway-local atomic outcome of final-event inbox, intents, and progress. */
public class FinalMatchingEventFixDeliveryApplicationService
    implements FinalMatchingEventFixDeliveryHandler {
  private final JdbcFinalFixDeliveryStore store;
  private final FinalMatchingEventFixDeliveryPlanner planner;
  private final Clock clock;

  /** Creates the application service with persistence, planning, and UTC-time collaborators. */
  public FinalMatchingEventFixDeliveryApplicationService(
      JdbcFinalFixDeliveryStore store, FinalMatchingEventFixDeliveryPlanner planner, Clock clock) {
    this.store = store;
    this.planner = planner;
    this.clock = clock;
  }

  /** Persists one final event and all its recipient report intents in one local transaction. */
  @Override
  @Transactional
  public FinalMatchingEventFixDeliveryOutcome persist(
      FinalMatchingEventEnvelope envelope, int kafkaPartition, long kafkaOffset) {
    final long receivedAtUnixMs = clock.millis();
    final var outcome = persistIntents(envelope, kafkaPartition, kafkaOffset, receivedAtUnixMs);
    if (outcome == FinalMatchingEventFixDeliveryOutcome.DUPLICATE) {
      store.advanceDuplicateProgress(kafkaPartition, kafkaOffset, receivedAtUnixMs);
    } else {
      store.advanceProgress(kafkaPartition, kafkaOffset, receivedAtUnixMs);
    }
    return outcome;
  }

  /** Persists a visible final event using the cursor's independently established predecessor. */
  @Override
  @Transactional
  public FinalMatchingEventFixDeliveryOutcome persistVerified(
      FinalMatchingEventEnvelope envelope, ReadPosition position) {
    Objects.requireNonNull(position, "verified Kafka position");
    final long receivedAtUnixMs = clock.millis();
    final var outcome = persistIntents(
        envelope, position.partition(), position.offset(), receivedAtUnixMs);
    store.advanceVerifiedProgress(position, envelope, receivedAtUnixMs,
        outcome == FinalMatchingEventFixDeliveryOutcome.DUPLICATE);
    return outcome;
  }

  private FinalMatchingEventFixDeliveryOutcome persistIntents(
      FinalMatchingEventEnvelope envelope, int kafkaPartition, long kafkaOffset,
      long receivedAtUnixMs) {
    if (!store.claimInbox(envelope, receivedAtUnixMs)) {
      return FinalMatchingEventFixDeliveryOutcome.DUPLICATE;
    }
    final List<FinalFixDeliveryIntent> intents =
        planner.plan(envelope, kafkaPartition, kafkaOffset, receivedAtUnixMs);
    store.recordDeliveryIntents(intents);
    return FinalMatchingEventFixDeliveryOutcome.APPLIED;
  }
}
