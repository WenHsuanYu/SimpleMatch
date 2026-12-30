package com.simplematch.quickfixgateway.operations;

import com.simplematch.marketreference.MatchingTopologyProfile;
import java.time.Duration;
import java.time.Instant;

/**
 * Pure policy that converts normalized technical facts into a Gateway-domain admission decision.
 *
 * <p>Infrastructure adapters are responsible for collecting Kubernetes, Kafka, and service status.
 * This facade composes focused readiness checks over stable domain values and has no transport-side
 * effects.
 */
public final class TradingSystemStatusEvaluator {
  private final int expectedPartitionCount;
  private final TradingSystemComponentAssessment componentAssessment;
  private final MatchingFleetReadinessAssessment matchingFleetAssessment;
  private final CriticalConsumerReadinessAssessment criticalConsumerAssessment;

  /** Creates a readiness policy for the explicitly selected immutable Matching topology. */
  public TradingSystemStatusEvaluator(
      MatchingTopologyProfile profile,
      Duration staleStatusAfter,
      Duration warningOldestEventAfter,
      Duration pauseOldestEventAfter) {
    expectedPartitionCount =
        OperationalStatusValidation.required(profile, "profile").partitionCount();
    final TradingSystemReadinessThresholds thresholds =
        new TradingSystemReadinessThresholds(
            expectedPartitionCount,
            staleStatusAfter,
            warningOldestEventAfter,
            pauseOldestEventAfter);
    componentAssessment = new TradingSystemComponentAssessment(thresholds);
    matchingFleetAssessment = new MatchingFleetReadinessAssessment(thresholds, componentAssessment);
    criticalConsumerAssessment =
        new CriticalConsumerReadinessAssessment(thresholds, componentAssessment);
  }

  int expectedPartitionCount() {
    return expectedPartitionCount;
  }

  /** Evaluates one complete status observation at a caller-supplied time. */
  public TradingSystemStatus evaluate(TradingSystemObservation observation, Instant now) {
    return assessComponents(observation, now, true).toStatus();
  }

  TradingSystemStatus evaluateWhileOpen(
      TradingSystemObservation observation,
      Instant now,
      OpenProgressEvidence progress,
      GatewayBacklogPolicy policy) {
    final TradingSystemAssessment assessment = assessComponents(observation, now, false);
    policy.assess(progress.matching(), assessment);
    policy.assessCriticalConsumers(progress.critical(), assessment);
    return assessment.toStatus();
  }

  /** Pairs source-comparable Matching and critical-consumer progress snapshots for OPEN checks. */
  record OpenProgressEvidence(
      MatchingSourceProgressHistory.Snapshot matching,
      CriticalConsumerProgressHistory.Snapshot critical) {}

  private TradingSystemAssessment assessComponents(
      TradingSystemObservation observation, Instant now, boolean requireCaughtUp) {
    final TradingSystemObservation requiredObservation =
        OperationalStatusValidation.required(observation, "observation");
    final TradingSystemAssessment assessment =
        new TradingSystemAssessment(
            requiredObservation.riskStatus().identity(),
            OperationalStatusValidation.required(now, "now"));

    componentAssessment.assessRisk(requiredObservation.riskStatus(), assessment);
    matchingFleetAssessment.assess(
        requiredObservation.matchingFleet(), assessment, requireCaughtUp);
    criticalConsumerAssessment.assess(
        requiredObservation.criticalConsumers(), assessment, requireCaughtUp);
    componentAssessment.assessKafka(requiredObservation.kafkaStatus(), assessment);
    return assessment;
  }
}
