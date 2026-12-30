package com.simplematch.quickfixgateway.operations;

import com.simplematch.marketreference.MatchingTopologyProfile;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.stream.IntStream;

/** Creates complete, internally consistent Phase 1 operational status observations for tests. */
public final class TradingSystemStatusFixtures {
  private TradingSystemStatusFixtures() {}

  /** Creates the complete Local ready observation for a public admission seam. */
  public static TradingSystemObservation readyObservation(Instant observedAt) {
    return readyObservation(observedAt, MatchingTopologyProfile.FIVE_PARTITIONS);
  }

  static TradingSystemObservation readyObservation(
      Instant observedAt, MatchingTopologyProfile profile) {
    final int partitionCount = profile.partitionCount();
    final TradingIdentity identity = identity();
    final List<MatchingPartitionStatus> matchingPartitions =
        IntStream.range(0, partitionCount)
            .mapToObj(
                partitionId ->
                    new MatchingPartitionStatus(
                        new MatchingPartitionStatus.OwnerRef(
                            partitionId, "matching-" + partitionId),
                        OperationalComponentState.READY,
                        identity,
                        new MatchingPartitionStatus.Progress(true, 500, 500, Optional.empty()),
                        observedAt,
                        "READY"))
            .toList();
    final List<CriticalConsumerStatus> consumers =
        List.of(
            consumer(CriticalConsumer.PERSISTENCE, observedAt, partitionCount),
            consumer(CriticalConsumer.ACCOUNT, observedAt, partitionCount),
            consumer(CriticalConsumer.QUICKFIX, observedAt, partitionCount));
    return new TradingSystemObservation(
        new RiskStatus(OperationalComponentState.READY, identity, observedAt, "READY"),
        new MatchingFleetStatus(matchingPartitions, observedAt),
        consumers,
        new KafkaStatus(
            OperationalComponentState.READY,
            new KafkaStatus.TopicTopology(
                partitionCount, partitionCount, "command-topic-id", "events-topic-id"),
            false,
            observedAt,
            "READY"));
  }

  static TradingSystemObservation withMatchingState(
      TradingSystemObservation source, int partitionId, OperationalComponentState state) {
    final List<MatchingPartitionStatus> partitions =
        new ArrayList<>(source.matchingFleet().partitions());
    final MatchingPartitionStatus current = partitions.get(partitionId);
    partitions.set(
        partitionId,
        new MatchingPartitionStatus(
            current.owner(),
            state,
            current.identity(),
            new MatchingPartitionStatus.Progress(
                current.progress().recoveryComplete(),
                current.progress().committedOffset(),
                current.progress().endOffset(),
                Optional.empty()),
            current.observedAt(),
            "TEST_OVERRIDE"));
    return copyWithMatching(source, partitions);
  }

  static TradingSystemObservation withMatchingIdentity(
      TradingSystemObservation source, int partitionId, TradingIdentity identity) {
    final List<MatchingPartitionStatus> partitions =
        new ArrayList<>(source.matchingFleet().partitions());
    final MatchingPartitionStatus current = partitions.get(partitionId);
    partitions.set(
        partitionId,
        new MatchingPartitionStatus(
            current.owner(),
            current.state(),
            identity,
            new MatchingPartitionStatus.Progress(
                current.progress().recoveryComplete(),
                current.progress().committedOffset(),
                current.progress().endOffset(),
                Optional.empty()),
            current.observedAt(),
            "TEST_OVERRIDE"));
    return copyWithMatching(source, partitions);
  }

  static TradingSystemObservation withCriticalOldestAge(
      TradingSystemObservation source,
      CriticalConsumer component,
      int partitionId,
      Duration oldestUnprocessedAge) {
    final List<CriticalConsumerStatus> consumers = new ArrayList<>(source.criticalConsumers());
    final int index =
        consumers.indexOf(
            consumers.stream()
                .filter(status -> status.component() == component)
                .findFirst()
                .orElseThrow());
    final CriticalConsumerStatus current = consumers.get(index);
    final List<ConsumerPartitionProgress> progress = new ArrayList<>(current.partitionProgress());
    final ConsumerPartitionProgress existing = progress.get(partitionId);
    progress.set(
        partitionId,
        new ConsumerPartitionProgress(
            existing.partitionId(),
            existing.committedOffset(),
            existing.endOffset() + 1,
            Optional.of(oldestUnprocessedAge)));
    consumers.set(
        index,
        new CriticalConsumerStatus(
            current.component(),
            current.state(),
            progress,
            current.observedAt(),
            current.reason()));
    return new TradingSystemObservation(
        source.riskStatus(), source.matchingFleet(), consumers, source.kafkaStatus());
  }

  static TradingSystemObservation withKafkaEventIdentityConflict(TradingSystemObservation source) {
    final KafkaStatus kafka = source.kafkaStatus();
    return new TradingSystemObservation(
        source.riskStatus(),
        source.matchingFleet(),
        source.criticalConsumers(),
        new KafkaStatus(
            kafka.state(),
            kafka.topology(),
            true,
            kafka.observedAt(),
            "EVENT_ID_PAYLOAD_CONFLICT"));
  }

  static TradingIdentity identity() {
    return new TradingIdentity(
        "2026-08-11-XTAI",
        new TradingIdentity.ArtifactDescriptor("market-reference-2026-08-11", "e4a1bdc9"),
        new TradingIdentity.SchemaVersions(1, 1),
        "lmax-matching-v1",
        "sha256:matching-image-20260811");
  }

  static TradingIdentity differentArtifactIdentity() {
    return new TradingIdentity(
        "2026-08-11-XTAI",
        new TradingIdentity.ArtifactDescriptor("market-reference-2026-08-11-revised", "c0ffee12"),
        new TradingIdentity.SchemaVersions(1, 1),
        "lmax-matching-v1",
        "sha256:matching-image-20260811");
  }

  private static CriticalConsumerStatus consumer(
      CriticalConsumer component, Instant observedAt, int partitionCount) {
    final List<ConsumerPartitionProgress> progress =
        IntStream.range(0, partitionCount)
            .mapToObj(partitionId ->
                new ConsumerPartitionProgress(partitionId, 500, 500, Optional.empty()))
            .toList();
    return new CriticalConsumerStatus(
        component, OperationalComponentState.READY, progress, observedAt, "READY");
  }

  private static TradingSystemObservation copyWithMatching(
      TradingSystemObservation source, List<MatchingPartitionStatus> partitions) {
    return new TradingSystemObservation(
        source.riskStatus(),
        new MatchingFleetStatus(partitions, source.matchingFleet().observedAt()),
        source.criticalConsumers(),
        source.kafkaStatus());
  }
}
