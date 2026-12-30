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
            .filter(partition -> partition.backlog().firstObservedAt().isPresent())
            .map(partition -> new MatchingWindow(
                partition.owner().partitionId(),
                partition.backlog().firstObservedAt(),
                partition.backlog().lastDurableAdvanceAt(),
                partition.backlog().maximumObservedOffsetGap()))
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
    return new SourceFacts(
        new TopicGeneration(
            sourceIdentifier(kafka.topology().commandTopicId()),
            sourceIdentifier(kafka.topology().eventTopicId())),
        new ObservationTimes(
            kafka.observedAt(),
            observation.riskStatus().observedAt(),
            observation.matchingFleet().observedAt()),
        new FleetSummary(
            owners.size(),
            owners.stream().limit(partitionLimit).map(OwnerFacts::from).toList()),
        new ConsumerSummary(
            consumers.size(),
            consumers.stream().limit(CriticalConsumer.values().length)
                .map(consumer -> new ConsumerFacts(consumer.component(), consumer.state(),
                    consumer.observedAt(), consumer.partitionProgress().size(),
                    consumer.partitionProgress().stream().limit(partitionLimit)
                        .map(ConsumerPosition::from).toList()))
                .toList()));
  }

  private static String sourceIdentifier(String value) {
    return value != null && SOURCE_IDENTIFIER.matcher(value).matches()
        ? value : "UNVERIFIED";
  }

  private record TopicGeneration(String commandTopicId, String eventTopicId) {}

  private record ObservationTimes(Instant kafka, Instant risk, Instant fleet) {}

  private record FleetSummary(int ownerCount, List<OwnerFacts> owners) {}

  private record ConsumerSummary(int consumerCount, List<ConsumerFacts> consumers) {}

  private record SourceFacts(
      TopicGeneration topics,
      ObservationTimes observedAt,
      FleetSummary fleet,
      ConsumerSummary consumers) {}

  private record OwnerFacts(
      MatchingPartitionStatus.OwnerRef owner,
      OperationalComponentState state,
      MatchingPartitionStatus.Progress progress,
      Instant observedAt) {
    private static OwnerFacts from(MatchingPartitionStatus owner) {
      return new OwnerFacts(
          new MatchingPartitionStatus.OwnerRef(
              owner.owner().partitionId(), sourceIdentifier(owner.owner().ownerId())),
          owner.state(),
          owner.progress(),
          owner.observedAt());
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
