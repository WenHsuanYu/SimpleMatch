package com.simplematch.quickfixgateway.operations;

import com.simplematch.marketreference.MatchingTopologyProfile;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Bounded, source-bound Matching observations for eventual empirical calibration.
 *
 * <p>Only Kafka durable committed-next and its read-committed visible end are comparable offsets.
 * The observed gap is not the number or age of FIX orders. Incomparable evidence
 * prevents admission; policy evaluation remains the responsibility of the Gateway.
 */
final class MatchingSourceProgressHistory {
  private static final int MAX_PARTITIONS = Arrays.stream(MatchingTopologyProfile.values())
      .mapToInt(MatchingTopologyProfile::partitionCount).max().orElseThrow();
  private static final Snapshot UNTRUSTED = new Snapshot(false, List.of());

  private final int partitionCount;
  private final Duration sourceValidity;
  private Map<Integer, Partition> latest = Map.of();
  private Snapshot acceptedSnapshot = UNTRUSTED;
  private ComparisonBaseline lastAccepted;
  private SourceIdentity openedSource;

  MatchingSourceProgressHistory(int partitionCount, Duration sourceValidity) {
    if (partitionCount <= 0 || partitionCount > MAX_PARTITIONS) {
      throw new IllegalArgumentException("unsupported Matching partition count");
    }
    this.partitionCount = partitionCount;
    this.sourceValidity = OperationalStatusValidation.nonNegative(
        sourceValidity, "sourceValidity");
  }

  void observe(TradingSystemObservation observation, Instant observedAt) {
    if (!trustedSources(observation, observedAt)) {
      invalidate();
      return;
    }
    if (!latest.isEmpty() && !trustedAt(observedAt)) {
      // Expiry ends the observation window, not the last accepted source baseline.
      invalidate();
    }
    final KafkaStatus kafka = observation.kafkaStatus();
    final TopicGeneration topics =
        new TopicGeneration(kafka.commandTopicId(), kafka.eventTopicId());
    final SourceIdentity currentSource =
        new SourceIdentity(topics, observation.riskStatus().identity());
    if (openedSource != null && !openedSource.equals(currentSource)) {
      // A different journal or trading identity cannot replace an opened trading day.
      invalidate();
      return;
    }
    final ComparisonBaseline previousAccepted = lastAccepted;
    final boolean sameKafkaTopic = previousAccepted != null
        && topics.commandsTopicId()
            .equals(previousAccepted.sourceIdentity().topics().commandsTopicId());
    final boolean changedTopics = previousAccepted != null
        && !topics.equals(previousAccepted.sourceIdentity().topics());
    final boolean sameSource = previousAccepted != null
        && currentSource.equals(previousAccepted.sourceIdentity()) && !latest.isEmpty();
    final boolean recovering = previousAccepted != null && latest.isEmpty();
    // Risk and fleet are independently sampled authorities; a Topic/identity change
    // must not reset their timestamps or requalify a stale failed collection.
    if (previousAccepted != null
        && (observation.riskStatus().observedAt().isBefore(previousAccepted.riskObservedAt())
            || (!currentSource.tradingIdentity().equals(
                previousAccepted.sourceIdentity().tradingIdentity())
                && !observation.riskStatus().observedAt()
                    .isAfter(previousAccepted.riskObservedAt()))
            || observation.matchingFleet().observedAt()
                .isBefore(previousAccepted.fleetObservedAt())
            || (recovering
                && (!observation.riskStatus().observedAt()
                    .isAfter(previousAccepted.riskObservedAt())
                    || !observation.matchingFleet().observedAt()
                        .isAfter(previousAccepted.fleetObservedAt()))))) {
      invalidate();
      return;
    }
    final Map<Integer, Partition> updated = new HashMap<>();
    for (MatchingPartitionStatus partition : observation.matchingFleet().partitions()) {
      final Partition previousKafka = sameKafkaTopic
          ? previousAccepted.partitions().get(partition.partitionId()) : null;
      if (previousKafka != null && !consistentKafkaProgress(previousKafka, partition, kafka)) {
        invalidate();
        return;
      }
      // Topic or Risk generation changes cannot reauthorize an older Owner incarnation.
      final Partition previousOwner = previousAccepted == null ? null
          : previousAccepted.partitions().get(partition.partitionId());
      if (previousOwner != null && !consistentOwnerProgress(previousOwner, partition)) {
        invalidate();
        return;
      }
      if (previousOwner != null
          && (kafka.observedAt().isBefore(previousOwner.kafkaObservedAt())
              || (changedTopics && !kafka.observedAt().isAfter(previousOwner.kafkaObservedAt()))
              || (recovering
                  && (!kafka.observedAt().isAfter(previousOwner.kafkaObservedAt())
                      || !partition.observedAt().isAfter(previousOwner.ownerObservedAt()))))) {
        invalidate();
        return;
      }
      Partition previous = sameSource ? latest.get(partition.partitionId()) : null;
      if (previous != null && !previous.ownerId().equals(partition.ownerId())) {
        // A replaced owner has a different progress epoch, even at identical offsets.
        previous = null;
      }
      if (previous != null && sameObservation(previous, partition, kafka)) {
        updated.put(partition.partitionId(), previous);
        continue;
      }
      final long gap = partition.endOffset() - partition.committedOffset();
      final Optional<Instant> firstBacklogAt = gap == 0 ? Optional.empty()
          : previous != null && previous.committedVisibleEnd() > previous.committedNext()
              ? previous.firstObservedBacklogAt() : Optional.of(kafka.observedAt());
      final Optional<Instant> lastAdvance = previous != null
          && partition.committedOffset() > previous.committedNext()
              ? Optional.of(kafka.observedAt())
              : previous != null ? previous.lastDurableAdvanceAt() : Optional.empty();
      final long maximumGap = previous == null ? gap
          : Math.max(previous.maximumObservedOffsetGap(), gap);
      updated.put(partition.partitionId(), new Partition(
          partition.partitionId(), partition.ownerId(), partition.committedOffset(),
          partition.endOffset(), firstBacklogAt, lastAdvance, maximumGap,
          kafka.observedAt(), partition.observedAt(), partition.nativeCapacity()));
    }
    latest = Map.copyOf(updated);
    acceptedSnapshot = new Snapshot(true, latest.values().stream()
        .sorted(Comparator.comparingInt(Partition::partitionId)).toList());
    // A failed collection discards the diagnostic window, not the last proven Kafka boundary.
    lastAccepted = new ComparisonBaseline(currentSource, latest,
        observation.riskStatus().observedAt(), observation.matchingFleet().observedAt());
  }

  Snapshot snapshot(Instant now) {
    return trustedAt(now) ? acceptedSnapshot : UNTRUSTED;
  }

  boolean trustedAt(Instant now) {
    Objects.requireNonNull(now, "now");
    return latest.size() == partitionCount && lastAccepted != null
        && fresh(lastAccepted.riskObservedAt(), now)
        && fresh(lastAccepted.fleetObservedAt(), now)
        && latest.values().stream().allMatch(partition ->
            fresh(partition.kafkaObservedAt(), now)
                && fresh(partition.ownerObservedAt(), now));
  }

  void invalidate() {
    latest = Map.of();
    acceptedSnapshot = UNTRUSTED;
  }

  /** Pins the accepted source and trading identity on the first explicit OPEN. */
  void pinOpenedSource() {
    if (openedSource == null) {
      openedSource = lastAccepted.sourceIdentity();
    }
  }

  Optional<TradingIdentity> openedTradingIdentity() {
    return Optional.ofNullable(openedSource).map(SourceIdentity::tradingIdentity);
  }

  private boolean trustedSources(TradingSystemObservation observation, Instant now) {
    Objects.requireNonNull(observation, "observation");
    Objects.requireNonNull(now, "now");
    final KafkaStatus kafka = observation.kafkaStatus();
    final RiskStatus risk = observation.riskStatus();
    final MatchingFleetStatus fleet = observation.matchingFleet();
    if (risk.state() != OperationalComponentState.READY
        || kafka.state() != OperationalComponentState.READY
        || kafka.sameEventIdDifferentPayload()
        || kafka.commandTopicId() == null || kafka.eventTopicId() == null
        || kafka.commandPartitionCount() != partitionCount
        || kafka.eventPartitionCount() != partitionCount
        || fleet.partitions().size() != partitionCount
        || !fresh(risk.observedAt(), now)
        || !fresh(kafka.observedAt(), now)
        || !fresh(fleet.observedAt(), now)) {
      return false;
    }
    final Set<Integer> partitions = new HashSet<>();
    final Set<String> owners = new HashSet<>();
    for (MatchingPartitionStatus partition : fleet.partitions()) {
      if (partition.partitionId() >= partitionCount
          || !partitions.add(partition.partitionId())
          || !owners.add(partition.ownerId())
          || partition.state() != OperationalComponentState.READY
          || !partition.ownershipPermit() || !partition.recoveryComplete()
          || !partition.identity().equals(risk.identity())
          || !fresh(partition.observedAt(), now)
          || partition.committedOffset() > partition.endOffset()) {
        return false;
      }
    }
    return partitions.size() == partitionCount;
  }

  private boolean fresh(Instant sample, Instant now) {
    return !sample.isAfter(now)
        && Duration.between(sample, now).compareTo(sourceValidity) <= 0;
  }

  private static boolean consistentKafkaProgress(
      Partition previous, MatchingPartitionStatus current, KafkaStatus kafka) {
    return !(current.committedOffset() < previous.committedNext()
        || current.endOffset() < previous.committedVisibleEnd()
        || kafka.observedAt().isBefore(previous.kafkaObservedAt())
        || (kafka.observedAt().equals(previous.kafkaObservedAt())
            && (current.committedOffset() != previous.committedNext()
                || current.endOffset() != previous.committedVisibleEnd())));
  }

  private static boolean consistentOwnerProgress(
      Partition previous, MatchingPartitionStatus current) {
    return !((!previous.ownerId().equals(current.ownerId())
            && !current.observedAt().isAfter(previous.ownerObservedAt()))
        || (previous.ownerId().equals(current.ownerId())
            && (current.observedAt().isBefore(previous.ownerObservedAt())
                || !consistentNativeCapacity(previous, current)
                || (current.observedAt().equals(previous.ownerObservedAt())
                    && !current.nativeCapacity().equals(previous.nativeCapacity())))));
  }

  private static boolean consistentNativeCapacity(
      Partition previous, MatchingPartitionStatus current) {
    if (previous.nativeCapacity().isEmpty()) {
      return true;
    }
    if (current.nativeCapacity().isEmpty()) {
      return false;
    }
    final MatchingNativeCapacity before = previous.nativeCapacity().orElseThrow();
    final MatchingNativeCapacity after = current.nativeCapacity().orElseThrow();
    return before.inputRing().capacity() == after.inputRing().capacity()
        && before.outputRing().capacity() == after.outputRing().capacity()
        && before.pendingPublicationsCapacity() == after.pendingPublicationsCapacity()
        // Native high-watermarks are process-local atomic maxima. A decrease from the
        // same process incarnation is conflicting source evidence, not a new window.
        && after.inputRing().highWatermark() >= before.inputRing().highWatermark()
        && after.outputRing().highWatermark() >= before.outputRing().highWatermark();
  }

  private static boolean sameObservation(
      Partition previous, MatchingPartitionStatus current, KafkaStatus kafka) {
    return kafka.observedAt().equals(previous.kafkaObservedAt())
        && current.observedAt().equals(previous.ownerObservedAt())
        && current.committedOffset() == previous.committedNext()
        && current.endOffset() == previous.committedVisibleEnd()
        && current.nativeCapacity().equals(previous.nativeCapacity());
  }

  /** One source-comparable partition record; timestamps conservatively use sample start. */
  record Partition(
      int partitionId, String ownerId, long committedNext, long committedVisibleEnd,
      Optional<Instant> firstObservedBacklogAt, Optional<Instant> lastDurableAdvanceAt,
      long maximumObservedOffsetGap, Instant kafkaObservedAt, Instant ownerObservedAt,
      Optional<MatchingNativeCapacity> nativeCapacity) {}

  record Snapshot(boolean trusted, List<Partition> partitions) {
    Snapshot {
      partitions = List.copyOf(partitions);
    }
  }

  private record TopicGeneration(String commandsTopicId, String eventsTopicId) {}

  private record SourceIdentity(TopicGeneration topics, TradingIdentity tradingIdentity) {}

  private record ComparisonBaseline(
      SourceIdentity sourceIdentity, Map<Integer, Partition> partitions,
      Instant riskObservedAt, Instant fleetObservedAt) {
    ComparisonBaseline {
      partitions = Map.copyOf(partitions);
    }
  }
}
