package com.simplematch.quickfixgateway.operations;

import com.simplematch.marketreference.MatchingTopologyProfile;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Holds the process-local observation history needed for an explicit Gateway open decision. */
final class OperationalState {
  private static final String REJECTED_RECOVERY_REASON =
      "OBSERVATION_NOT_FRESH_AFTER_DURABLE_QUARANTINE";
  private static final int MAX_TRACKED_PARTITIONS =
      Arrays.stream(MatchingTopologyProfile.values())
          .mapToInt(MatchingTopologyProfile::partitionCount).max().orElseThrow();
  private TradingSystemObservation latestObservation;
  private int consecutiveOpenEligibleChecks;
  private CriticalConsumer knownQuarantine;
  private Instant quarantineAt;
  private boolean rejectedRecoveryObservation;
  private TradingIdentity closeIdentity;
  private final Map<String, Instant> sourceObservedAtHighWatermarks = new HashMap<>();
  private final MatchingSourceProgressHistory matchingProgress;
  private final CriticalConsumerProgressHistory criticalProgress;
  private final Optional<GatewayBacklogPolicy> backlogPolicy;

  OperationalState(int expectedPartitionCount, Duration sourceValidity,
      Optional<GatewayBacklogPolicy> backlogPolicy) {
    matchingProgress = new MatchingSourceProgressHistory(expectedPartitionCount, sourceValidity);
    criticalProgress = new CriticalConsumerProgressHistory(expectedPartitionCount, sourceValidity);
    this.backlogPolicy = Objects.requireNonNull(backlogPolicy, "backlogPolicy");
  }

  /** Records a report without carrying an expired qualification streak across a reporting gap. */
  TradingSystemStatus report(
      TradingSystemObservation observation, TradingSystemStatusEvaluator evaluator, Instant now,
      boolean alreadyOpen) {
    final TradingSystemObservation requiredObservation =
        OperationalStatusValidation.required(observation, "observation");
    final TradingSystemStatus evaluated =
        withOpenedIdentity(evaluator.evaluate(requiredObservation, now));
    // Evaluate outstanding deadlines before a late report can replace their evidence.
    final Optional<TradingSystemStatus> priorOpenStatus = alreadyOpen && backlogPolicy.isPresent()
        ? Optional.of(current(evaluator, now, true)) : Optional.empty();
    // Track every source independently, even for an unsafe or incomplete collection.
    // An older READY cannot lower the comparison baseline for a later replay.
    final boolean newCollection = sourcesAdvanced(requiredObservation, now);
    if (knownQuarantine != null && !evaluated.isOpenEligible()) {
      invalidateProgress();
      return current(evaluator, now);
    }
    // New evidence is mandatory to release the *sticky* quarantine, but it is
    // not required on every healthy OPEN poll after that quarantine is cleared.
    final boolean olderThanQuarantine =
        quarantineAt != null && !observedAfterQuarantine(requiredObservation, now);
    final boolean replayAgainstStickyQuarantine = knownQuarantine != null && !newCollection;
    if (olderThanQuarantine || replayAgainstStickyQuarantine) {
      invalidateProgress();
      consecutiveOpenEligibleChecks = 0;
      if (knownQuarantine != null) {
        return current(evaluator, now);
      }
      if (evaluated.readiness() == TradingReadiness.INTERRUPT_REQUIRED) {
        // The quarantine freshness barrier qualifies recovery evidence only.
        // It must never downgrade a newly confirmed integrity contradiction
        // into PAUSE, which would leave FIX cancellation admission enabled.
        latestObservation = requiredObservation;
        rejectedRecoveryObservation = false;
        return evaluated;
      }
      rejectedRecoveryObservation = true;
      return new TradingSystemStatus(
          TradingReadiness.PAUSE_REQUIRED, Optional.ofNullable(closeIdentity),
          List.of(REJECTED_RECOVERY_REASON), List.of(), now);
    }
    if (latestObservation != null
        && !evaluator.evaluate(latestObservation, now).isOpenEligible()) {
      consecutiveOpenEligibleChecks = 0;
    }
    final boolean sameSource = sameSourceAuthority(requiredObservation, latestObservation);
    final boolean sameQualification = sameSource
        && sameMatchingOwners(requiredObservation, latestObservation);
    if (evaluated.readiness() == TradingReadiness.INTERRUPT_REQUIRED) {
      invalidateProgress();
    } else {
      matchingProgress.observe(requiredObservation, now);
      if (backlogPolicy.isPresent() && matchingProgress.trustedAt(now)) {
        criticalProgress.observe(requiredObservation.kafkaStatus().topology().eventTopicId(),
            requiredObservation.criticalConsumers(), now);
      } else {
        criticalProgress.invalidate();
      }
    }
    final TradingSystemStatus status = requireTrustedProgress(evaluated, now);
    if (knownQuarantine != null && !status.isOpenEligible()) {
      consecutiveOpenEligibleChecks = 0;
      return current(evaluator, now);
    }
    latestObservation = requiredObservation;
    rejectedRecoveryObservation = false;
    knownQuarantine = null;
    status.identity().ifPresent(identity -> closeIdentity = identity);
    if (status.isOpenEligible()) {
      consecutiveOpenEligibleChecks = !newCollection ? 0
          : sameQualification
              ? Math.min(consecutiveOpenEligibleChecks, Integer.MAX_VALUE - 1) + 1 : 1;
    } else {
      consecutiveOpenEligibleChecks = 0;
    }
    if (alreadyOpen && backlogPolicy.isPresent()
        && status.readiness() != TradingReadiness.INTERRUPT_REQUIRED) {
      if (!sameSource) {
        consecutiveOpenEligibleChecks = 0;
        return new TradingSystemStatus(
            TradingReadiness.PAUSE_REQUIRED, status.identity(),
            List.of("MATCHING_SOURCE_AUTHORITY_CHANGED"), status.warnings(), now);
      }
      final TradingSystemStatus currentStatus = current(evaluator, now, true);
      final TradingSystemStatus priorStatus = priorOpenStatus.orElseThrow();
      if (priorStatus.isOpenEligible()) {
        return currentStatus;
      }
      // A later caught-up sample cannot renew admission that already expired.
      consecutiveOpenEligibleChecks = 0;
      return currentStatus.readiness() == TradingReadiness.INTERRUPT_REQUIRED
          ? currentStatus : priorStatus;
    }
    return status;
  }

  TradingSystemStatus current(TradingSystemStatusEvaluator evaluator, Instant now) {
    return current(evaluator, now, false);
  }

  TradingSystemStatus current(
      TradingSystemStatusEvaluator evaluator, Instant now, boolean alreadyOpen) {
    if (knownQuarantine != null) {
      return new TradingSystemStatus(
          TradingReadiness.INTERRUPT_REQUIRED, Optional.ofNullable(closeIdentity),
          List.of("CRITICAL_CONSUMER_" + knownQuarantine + "_QUARANTINED"), List.of(), now);
    }
    if (rejectedRecoveryObservation) {
      return new TradingSystemStatus(
          TradingReadiness.PAUSE_REQUIRED, Optional.ofNullable(closeIdentity),
          List.of(REJECTED_RECOVERY_REASON), List.of(), now);
    }
    if (latestObservation == null) {
      return new TradingSystemStatus(
          TradingReadiness.PAUSE_REQUIRED,
          // Retain a previously trusted identity strictly for Risk-owned close.
          // No complete observation means OPEN remains disallowed.
          Optional.ofNullable(closeIdentity),
          List.of("NO_OPERATIONAL_STATUS_OBSERVATION"),
          List.of(),
          now);
    }
    if (alreadyOpen && backlogPolicy.isPresent()) {
      return withOpenedIdentity(evaluator.evaluateWhileOpen(
          latestObservation,
          now,
          new TradingSystemStatusEvaluator.OpenProgressEvidence(
              matchingProgress.snapshot(now), criticalProgress.snapshot(now)),
          backlogPolicy.orElseThrow()));
    }
    return requireTrustedProgress(
        withOpenedIdentity(evaluator.evaluate(latestObservation, now)), now);
  }

  private TradingSystemStatus withOpenedIdentity(TradingSystemStatus status) {
    final Optional<TradingIdentity> openedIdentity = matchingProgress.openedTradingIdentity();
    if (openedIdentity.isEmpty() || openedIdentity.equals(status.identity())) {
      return status;
    }
    // Even a rejected report may trigger an immediate interrupt or subsequent explicit close.
    // Preserve the opened Risk close target without downgrading the reported severity.
    return new TradingSystemStatus(status.readiness(), openedIdentity, status.reasons(),
        status.warnings(), status.evaluatedAt());
  }

  private TradingSystemStatus requireTrustedProgress(
      TradingSystemStatus status, Instant now) {
    // Reject incomparable source evidence without weakening an existing PAUSE or INTERRUPT.
    if (!status.isOpenEligible()) {
      return status;
    }
    final var failures = new ArrayList<>(matchingProgress.trustedAt(now)
        ? backlogPolicy.map(policy -> policy.nativePressureFailures(matchingProgress.snapshot(now)))
            .orElse(List.of())
        : List.of("MATCHING_SOURCE_PROGRESS_UNVERIFIED"));
    if (backlogPolicy.isPresent() && !criticalProgress.trustedAt(now)) {
      failures.add("CRITICAL_CONSUMER_SOURCE_PROGRESS_UNVERIFIED");
    }
    return failures.isEmpty() ? status : new TradingSystemStatus(
        TradingReadiness.PAUSE_REQUIRED, status.identity(), failures, status.warnings(), now);
  }

  int consecutiveOpenEligibleChecks() {
    return consecutiveOpenEligibleChecks;
  }

  void pinOpenedSource() {
    matchingProgress.pinOpenedSource();
  }

  MatchingSourceProgressHistory.Snapshot matchingProgress(Instant now) {
    return matchingProgress.snapshot(now);
  }

  GatewayProtectionEvidence protectionEvidence(Instant now) {
    return protectionEvidence(now, latestObservation);
  }

  GatewayProtectionEvidence protectionEvidence(Instant now, TradingSystemObservation observation) {
    return new GatewayProtectionEvidence(observation, matchingProgress.snapshot(now),
        criticalProgress.snapshot(now), MAX_TRACKED_PARTITIONS);
  }

  void invalidateCollection() {
    latestObservation = null;
    rejectedRecoveryObservation = false;
    invalidateProgress();
    consecutiveOpenEligibleChecks = 0;
    // Do not discard source high-watermarks: a failed poll cannot make stale READY fresh.
  }

  void markDurableQuarantine(CriticalConsumer component, Instant confirmedAt) {
    invalidateProgress();
    knownQuarantine = OperationalStatusValidation.required(component, "component");
    quarantineAt = OperationalStatusValidation.required(confirmedAt, "confirmedAt");
    consecutiveOpenEligibleChecks = 0;
  }

  private void invalidateProgress() {
    matchingProgress.invalidate();
    criticalProgress.invalidate();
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

  /** Requires each authority to supply newer evidence, not merely a repeated READY evaluation. */
  private boolean sourcesAdvanced(TradingSystemObservation current, Instant now) {
    boolean allAdvanced = trackAdvance("risk", current.riskStatus().observedAt(), now);
    allAdvanced = trackAdvance("kafka", current.kafkaStatus().observedAt(), now)
        && allAdvanced;
    allAdvanced = trackAdvance("matching-fleet", current.matchingFleet().observedAt(), now)
        && allAdvanced;
    for (MatchingPartitionStatus partition : current.matchingFleet().partitions()) {
      if (partition.owner().partitionId() >= MAX_TRACKED_PARTITIONS) {
        allAdvanced = false;
        continue;
      }
      allAdvanced = trackAdvance("matching-owner-" + partition.owner().partitionId(),
          partition.observedAt(), now) && allAdvanced;
    }
    for (CriticalConsumerStatus consumer : current.criticalConsumers()) {
      allAdvanced = trackAdvance("consumer-" + consumer.component(),
          consumer.observedAt(), now) && allAdvanced;
    }
    return allAdvanced;
  }

  private static boolean sameSourceAuthority(
      TradingSystemObservation current, TradingSystemObservation previous) {
    if (previous == null) {
      return true;
    }
    if (!current.riskStatus().identity().equals(previous.riskStatus().identity())) {
      return false;
    }
    return Objects.equals(current.kafkaStatus().topology().commandTopicId(),
        previous.kafkaStatus().topology().commandTopicId())
        && Objects.equals(current.kafkaStatus().topology().eventTopicId(),
            previous.kafkaStatus().topology().eventTopicId());
  }

  // Owner consistency qualifies an explicit OPEN, but replacement alone cannot revoke OPEN.
  private static boolean sameMatchingOwners(
      TradingSystemObservation current, TradingSystemObservation previous) {
    if (previous == null) {
      return true;
    }
    for (MatchingPartitionStatus partition : current.matchingFleet().partitions()) {
      if (previous.matchingFleet().partitions().stream().noneMatch(old ->
          old.owner().equals(partition.owner()))) {
        return false;
      }
    }
    return true;
  }

  private boolean trackAdvance(String source, Instant current, Instant now) {
    if (current.isAfter(now)) {
      // A broken future clock must not poison the authoritative source high-watermark.
      return false;
    }
    final Instant previous = sourceObservedAtHighWatermarks.get(source);
    if (previous == null || current.isAfter(previous)) {
      sourceObservedAtHighWatermarks.put(source, current);
    }
    return previous == null || current.isAfter(previous);
  }
}
