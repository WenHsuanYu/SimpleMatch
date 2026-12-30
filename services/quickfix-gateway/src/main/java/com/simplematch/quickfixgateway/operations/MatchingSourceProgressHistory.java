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
        new TopicGeneration(kafka.topology().commandTopicId(), kafka.topology().eventTopicId());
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
      final int partitionId = partition.owner().partitionId();
      final Partition previousKafka = sameKafkaTopic
          ? previousAccepted.partitions().get(partitionId) : null;
      if (previousKafka != null && !consistentKafkaProgress(previousKafka, partition, kafka)) {
        invalidate();
        return;
      }
      // Topic or Risk generation changes cannot reauthorize an older Owner incarnation.
      final Partition previousOwner = previousAccepted == null ? null
          : previousAccepted.partitions().get(partitionId);
      if (previousOwner != null && !consistentOwnerProgress(previousOwner, partition)) {
        invalidate();
        return;
      }
      if (previousOwner != null
          && (kafka.observedAt().isBefore(previousOwner.observedAt().kafka())
              || (changedTopics && !kafka.observedAt().isAfter(previousOwner.observedAt().kafka()))
              || (recovering
                  && (!kafka.observedAt().isAfter(previousOwner.observedAt().kafka())
                      || !partition.observedAt().isAfter(previousOwner.observedAt().owner()))))) {
        invalidate();
        return;
      }
      Partition previous = sameSource ? latest.get(partitionId) : null;
      if (previous != null && !previous.owner().ownerId().equals(partition.owner().ownerId())) {
        // A replaced owner has a different progress epoch, even at identical offsets.
        previous = null;
      }
      if (previous != null && sameObservation(previous, partition, kafka)) {
        updated.put(partitionId, previous);
        continue;
      }
      final var progress = partition.progress();
      final long gap = progress.endOffset() - progress.committedOffset();
      final Optional<Instant> firstBacklogAt = gap == 0 ? Optional.empty()
          : previous != null
              && previous.offsets().committedVisibleEnd() > previous.offsets().committedNext()
              ? previous.backlog().firstObservedAt() : Optional.of(kafka.observedAt());
      final Optional<Instant> lastAdvance = previous != null
          && progress.committedOffset() > previous.offsets().committedNext()
              ? Optional.of(kafka.observedAt())
              : previous != null ? previous.backlog().lastDurableAdvanceAt() : Optional.empty();
      final long maximumGap = previous == null ? gap
          : Math.max(previous.backlog().maximumObservedOffsetGap(), gap);
      updated.put(partitionId, new Partition(
          partition.owner(),
          new Partition.Offsets(progress.committedOffset(), progress.endOffset()),
          new Partition.BacklogWindow(firstBacklogAt, lastAdvance, maximumGap),
          new Partition.ObservedTimes(kafka.observedAt(), partition.observedAt()),
          progress.nativeCapacity()));
    }
    latest = Map.copyOf(updated);
    acceptedSnapshot = new Snapshot(true, latest.values().stream()
        .sorted(Comparator.comparingInt(p -> p.owner().partitionId())).toList());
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
            fresh(partition.observedAt().kafka(), now)
                && fresh(partition.observedAt().owner(), now));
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
    final var topology = kafka.topology();
    if (risk.state() != OperationalComponentState.READY
        || kafka.state() != OperationalComponentState.READY
        || kafka.sameEventIdDifferentPayload()
        || topology.commandTopicId() == null || topology.eventTopicId() == null
        || topology.commandPartitionCount() != partitionCount
        || topology.eventPartitionCount() != partitionCount
        || fleet.partitions().size() != partitionCount
        || !fresh(risk.observedAt(), now)
        || !fresh(kafka.observedAt(), now)
        || !fresh(fleet.observedAt(), now)) {
      return false;
    }
    final Set<Integer> partitions = new HashSet<>();
    final Set<String> owners = new HashSet<>();
    for (MatchingPartitionStatus partition : fleet.partitions()) {
      final var progress = partition.progress();
      if (partition.owner().partitionId() >= partitionCount
          || !partitions.add(partition.owner().partitionId())
          || !owners.add(partition.owner().ownerId())
          || partition.state() != OperationalComponentState.READY
          || !progress.recoveryComplete()
          || !partition.identity().equals(risk.identity())
          || !fresh(partition.observedAt(), now)
          || progress.committedOffset() > progress.endOffset()) {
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
    final var progress = current.progress();
    return !(progress.committedOffset() < previous.offsets().committedNext()
        || progress.endOffset() < previous.offsets().committedVisibleEnd()
        || kafka.observedAt().isBefore(previous.observedAt().kafka())
        || (kafka.observedAt().equals(previous.observedAt().kafka())
            && (progress.committedOffset() != previous.offsets().committedNext()
                || progress.endOffset() != previous.offsets().committedVisibleEnd())));
  }

  private static boolean consistentOwnerProgress(
      Partition previous, MatchingPartitionStatus current) {
    return !((!previous.owner().ownerId().equals(current.owner().ownerId())
            && !current.observedAt().isAfter(previous.observedAt().owner()))
        || (previous.owner().ownerId().equals(current.owner().ownerId())
            && (current.observedAt().isBefore(previous.observedAt().owner())
                || !consistentNativeCapacity(previous, current)
                || (current.observedAt().equals(previous.observedAt().owner())
                    && !current.progress().nativeCapacity().equals(previous.nativeCapacity())))));
  }

  private static boolean consistentNativeCapacity(
      Partition previous, MatchingPartitionStatus current) {
    if (previous.nativeCapacity().isEmpty()) {
      return true;
    }
    if (current.progress().nativeCapacity().isEmpty()) {
      return false;
    }
    final MatchingNativeCapacity before = previous.nativeCapacity().orElseThrow();
    final MatchingNativeCapacity after = current.progress().nativeCapacity().orElseThrow();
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
    final var progress = current.progress();
    return kafka.observedAt().equals(previous.observedAt().kafka())
        && current.observedAt().equals(previous.observedAt().owner())
        && progress.committedOffset() == previous.offsets().committedNext()
        && progress.endOffset() == previous.offsets().committedVisibleEnd()
        && progress.nativeCapacity().equals(previous.nativeCapacity());
  }

  /** One source-comparable partition record; timestamps conservatively use sample start. */
  record Partition(
      MatchingPartitionStatus.OwnerRef owner,
      Offsets offsets,
      BacklogWindow backlog,
      ObservedTimes observedAt,
      Optional<MatchingNativeCapacity> nativeCapacity) {
    record Offsets(long committedNext, long committedVisibleEnd) {}

    record BacklogWindow(
        Optional<Instant> firstObservedAt,
        Optional<Instant> lastDurableAdvanceAt,
        long maximumObservedOffsetGap) {}

    record ObservedTimes(Instant kafka, Instant owner) {}
  }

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
