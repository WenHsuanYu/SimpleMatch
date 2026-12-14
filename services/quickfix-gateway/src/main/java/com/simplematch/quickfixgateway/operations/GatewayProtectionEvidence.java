package com.simplematch.quickfixgateway.operations;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.regex.Pattern;

/** Immutable references to normalized facts; format only on a protective transition. */
record GatewayProtectionEvidence(
    TradingSystemObservation observation,
    MatchingSourceProgressHistory.Snapshot matchingHistory,
    CriticalConsumerProgressHistory.Snapshot criticalHistory,
    int partitionLimit) {
  private static final Pattern SOURCE_IDENTIFIER = Pattern.compile("[A-Za-z0-9:._-]{1,128}");

  @Override
  public String toString() {
    return "GatewayProtectionEvidence[observation="
        + (observation == null ? "UNVERIFIED" : facts())
        + ", matchingTrusted=" + matchingHistory.trusted()
        + ", matchingBacklog=" + matchingHistory.partitions().stream()
            .filter(partition -> partition.firstObservedBacklogAt().isPresent())
            .map(partition -> new MatchingWindow(partition.partitionId(),
                partition.firstObservedBacklogAt(), partition.lastDurableAdvanceAt(),
                partition.maximumObservedOffsetGap()))
            .toList()
        + ", criticalTrusted=" + criticalHistory.trusted()
        + ", criticalBacklog=" + criticalHistory.partitions().stream()
            .filter(partition -> partition.backlog().isPresent())
            .map(partition -> new ConsumerWindow(partition.component(),
                partition.progress().partitionId(), partition.backlog().orElseThrow()))
            .toList() + "]";
  }

  private SourceFacts facts() {
    final KafkaStatus kafka = observation.kafkaStatus();
    final var owners = observation.matchingFleet().partitions();
    final var consumers = observation.criticalConsumers();
    // Omit adapter reason strings, trading details and any data outside the fixed topology.
    return new SourceFacts(sourceIdentifier(kafka.commandTopicId()),
        sourceIdentifier(kafka.eventTopicId()), kafka.observedAt(),
        observation.riskStatus().observedAt(), observation.matchingFleet().observedAt(),
        owners.size(), owners.stream().limit(partitionLimit).map(OwnerFacts::from).toList(),
        consumers.size(), consumers.stream().limit(CriticalConsumer.values().length)
            .map(consumer -> new ConsumerFacts(consumer.component(), consumer.state(),
                consumer.observedAt(), consumer.partitionProgress().size(),
                consumer.partitionProgress().stream().limit(partitionLimit)
                    .map(ConsumerPosition::from).toList()))
            .toList());
  }

  private static String sourceIdentifier(String value) {
    return value != null && SOURCE_IDENTIFIER.matcher(value).matches()
        ? value : "UNVERIFIED";
  }

  private record SourceFacts(String commandTopicId, String eventTopicId, Instant kafkaObservedAt,
      Instant riskObservedAt, Instant fleetObservedAt, int ownerCount, List<OwnerFacts> owners,
      int consumerCount, List<ConsumerFacts> consumers) {}

  private record OwnerFacts(int partitionId, String ownerId, OperationalComponentState state,
      boolean ownershipPermit, boolean recoveryComplete, long committedNext,
      long committedVisibleEnd,
      Instant observedAt, Optional<MatchingNativeCapacity> nativeCapacity) {
    private static OwnerFacts from(MatchingPartitionStatus owner) {
      return new OwnerFacts(owner.partitionId(), sourceIdentifier(owner.ownerId()), owner.state(),
          owner.ownershipPermit(), owner.recoveryComplete(), owner.committedOffset(),
          owner.endOffset(), owner.observedAt(), owner.nativeCapacity());
    }
  }

  private record ConsumerFacts(CriticalConsumer component, OperationalComponentState state,
      Instant observedAt, int partitionCount, List<ConsumerPosition> positions) {}

  private record ConsumerPosition(int partitionId, long durableNext, long visibleWitnessNext,
      Optional<Duration> oldestObservedPendingAge) {
    private static ConsumerPosition from(ConsumerPartitionProgress progress) {
      return new ConsumerPosition(progress.partitionId(), progress.committedOffset(),
          progress.endOffset(), progress.oldestUnprocessedAge());
    }
  }

  private record MatchingWindow(int partitionId, Optional<Instant> firstObservedBacklogAt,
      Optional<Instant> lastDurableAdvanceAt, long maximumObservedOffsetGap) {}

  private record ConsumerWindow(CriticalConsumer component, int partitionId,
      CriticalConsumerProgressHistory.Window window) {}
}
