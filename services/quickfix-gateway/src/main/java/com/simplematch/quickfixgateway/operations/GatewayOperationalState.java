package com.simplematch.quickfixgateway.operations;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

/** Holds the process-local observation history needed for an explicit Gateway open decision. */
final class GatewayOperationalState {
  private TradingSystemObservation latestObservation;
  private int consecutiveOpenEligibleChecks;
  private CriticalConsumer knownQuarantine;
  private Instant quarantineAt;
  private TradingIdentity closeIdentity;

  /** Records a report without carrying an expired qualification streak across a reporting gap. */
  TradingSystemStatus report(
      TradingSystemObservation observation, TradingSystemStatusEvaluator evaluator, Instant now) {
    final TradingSystemObservation requiredObservation =
        OperationalStatusValidation.required(observation, "observation");
    final TradingSystemStatus status = evaluator.evaluate(requiredObservation, now);
    if (knownQuarantine != null && !status.isOpenEligible()) {
      return current(evaluator, now);
    }
    if (quarantineAt != null && !observedAfterQuarantine(requiredObservation, now)) {
      consecutiveOpenEligibleChecks = 0;
      if (knownQuarantine != null) {
        return current(evaluator, now);
      }
      return new TradingSystemStatus(
          TradingReadiness.PAUSE_REQUIRED, Optional.ofNullable(closeIdentity),
          List.of("OBSERVATION_PRECEDES_DURABLE_QUARANTINE"), List.of(), now);
    }
    if (latestObservation != null
        && !evaluator.evaluate(latestObservation, now).isOpenEligible()) {
      consecutiveOpenEligibleChecks = 0;
    }
    latestObservation = requiredObservation;
    knownQuarantine = null;
    status.identity().ifPresent(identity -> closeIdentity = identity);
    if (status.isOpenEligible()) {
      consecutiveOpenEligibleChecks++;
    } else {
      consecutiveOpenEligibleChecks = 0;
    }
    return status;
  }

  TradingSystemStatus current(TradingSystemStatusEvaluator evaluator, Instant now) {
    if (knownQuarantine != null) {
      return new TradingSystemStatus(
          TradingReadiness.INTERRUPT_REQUIRED, Optional.ofNullable(closeIdentity),
          List.of("CRITICAL_CONSUMER_" + knownQuarantine + "_QUARANTINED"), List.of(), now);
    }
    if (latestObservation == null) {
      return new TradingSystemStatus(
          TradingReadiness.PAUSE_REQUIRED,
          Optional.empty(),
          List.of("NO_OPERATIONAL_STATUS_OBSERVATION"),
          List.of(),
          now);
    }
    return evaluator.evaluate(latestObservation, now);
  }

  int consecutiveOpenEligibleChecks() {
    return consecutiveOpenEligibleChecks;
  }

  void markDurableQuarantine(CriticalConsumer component, Instant confirmedAt) {
    knownQuarantine = OperationalStatusValidation.required(component, "component");
    quarantineAt = OperationalStatusValidation.required(confirmedAt, "confirmedAt");
    consecutiveOpenEligibleChecks = 0;
  }

  void rememberRiskIdentityForClose(TradingIdentity identity) {
    final TradingIdentity trusted = OperationalStatusValidation.required(identity, "identity");
    if (knownQuarantine == null) {
      throw new IllegalStateException("Risk close identity may only supplement known quarantine");
    }
    if (closeIdentity != null && !closeIdentity.equals(trusted)) {
      throw new IllegalStateException(
          "Risk close identity conflicts with last complete observation");
    }
    closeIdentity = trusted;
  }

  private boolean observedAfterQuarantine(TradingSystemObservation observation, Instant now) {
    return afterQuarantine(observation.riskStatus().observedAt(), now)
        && afterQuarantine(observation.kafkaStatus().observedAt(), now)
        && afterQuarantine(observation.matchingFleet().observedAt(), now)
        && observation.matchingFleet().partitions().stream()
            .allMatch(partition -> afterQuarantine(partition.observedAt(), now))
        && observation.criticalConsumers().stream()
            .allMatch(consumer -> afterQuarantine(consumer.observedAt(), now));
  }

  private boolean afterQuarantine(Instant observedAt, Instant now) {
    return observedAt.isAfter(quarantineAt) && !observedAt.isAfter(now);
  }
}
