package com.simplematch.quickfixgateway.matching;

import com.simplematch.config.delivery.KafkaMatchingReadCursor.ReadPosition;
import com.simplematch.quickfixgateway.fix.FixDeliveryIntent;
import com.simplematch.quickfixgateway.store.JdbcFixDeliveryStore;
import java.time.Clock;
import java.util.List;
import java.util.Objects;
import org.springframework.transaction.annotation.Transactional;

/** Owns the Gateway-local atomic outcome of final-event inbox, intents, and progress. */
public class MatchingEventDeliveryService
    implements MatchingEventDeliveryHandler {
  private final JdbcFixDeliveryStore store;
  private final FixDeliveryPlanner planner;
  private final Clock clock;

  /** Creates the application service with persistence, planning, and UTC-time collaborators. */
  public MatchingEventDeliveryService(
      JdbcFixDeliveryStore store, FixDeliveryPlanner planner, Clock clock) {
    this.store = store;
    this.planner = planner;
    this.clock = clock;
  }

  /** Persists a visible final event using the cursor's independently established predecessor. */
  @Override
  @Transactional
  public DeliveryOutcome persistEvent(
      FinalMatchingEventDelivery delivery, ReadPosition position) {
    Objects.requireNonNull(delivery, "verified final Matching Event delivery");
    Objects.requireNonNull(position, "verified Kafka position");
    final long receivedAtUnixMs = clock.millis();
    final var outcome = persistIntents(delivery, position, receivedAtUnixMs);
    store.advanceVerifiedProgress(position, delivery.eventIdBytes(), receivedAtUnixMs,
        outcome == DeliveryOutcome.DUPLICATE);
    return outcome;
  }

  private DeliveryOutcome persistIntents(
      FinalMatchingEventDelivery delivery, ReadPosition position, long receivedAtUnixMs) {
    if (!store.claimInbox(delivery, receivedAtUnixMs)) {
      return DeliveryOutcome.DUPLICATE;
    }
    final List<FixDeliveryIntent> intents =
        planner.planDeliveries(delivery.event(), position.partition(), position.offset(), receivedAtUnixMs);
    store.recordDeliveryIntents(intents);
    return DeliveryOutcome.APPLIED;
  }
}
