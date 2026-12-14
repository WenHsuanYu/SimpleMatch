package com.simplematch.quickfixgateway.operations;

import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Tracks source-comparable durable progress without interpreting offset gaps as event counts. */
final class CriticalConsumerProgressHistory {
  private static final Snapshot UNTRUSTED = new Snapshot(false, List.of());
  private final int partitionCount;
  private final Duration sourceValidity;
  private Map<Coordinate, Partition> lastAccepted = Map.of();
  private Snapshot acceptedSnapshot = UNTRUSTED;
  private String eventTopicId;
  private boolean valid;

  CriticalConsumerProgressHistory(int partitionCount, Duration sourceValidity) {
    this.partitionCount = partitionCount;
    this.sourceValidity = sourceValidity;
  }

  /** Only complete observations on the already verified Kafka source may advance the baseline. */
  void observe(String topicId, List<CriticalConsumerStatus> consumers, Instant now) {
    if (valid && !trustedAt(now)) {
      // Expiry ends continuity but must not discard the accepted cursor baseline.
      invalidate();
    }
    final boolean sameTopic = Objects.equals(eventTopicId, topicId);
    final var updated = new HashMap<Coordinate, Partition>();
    final var observed = EnumSet.noneOf(CriticalConsumer.class);
    for (var consumer : consumers) {
      if (!observed.add(consumer.component())
          || !observeConsumer(consumer, now, sameTopic, updated)) {
        invalidate();
        return;
      }
    }
    if (topicId == null || observed.size() != CriticalConsumer.values().length) {
      invalidate();
      return;
    }
    lastAccepted = Map.copyOf(updated);
    acceptedSnapshot = new Snapshot(true, lastAccepted.values().stream()
        .sorted(Comparator.comparing(Partition::component)
            .thenComparingInt(p -> p.progress().partitionId())).toList());
    eventTopicId = topicId;
    valid = true;
  }

  private boolean observeConsumer(CriticalConsumerStatus consumer, Instant now, boolean sameTopic,
      Map<Coordinate, Partition> updated) {
    if (consumer.state() != OperationalComponentState.READY
        || !fresh(consumer.observedAt(), now)
        || consumer.partitionProgress().size() != partitionCount) {
      return false;
    }
    for (var progress : consumer.partitionProgress()) {
      final var coordinate = new Coordinate(consumer.component(), progress.partitionId());
      final var previous = lastAccepted.get(coordinate);
      if (progress.partitionId() >= partitionCount
          || progress.committedOffset() > progress.endOffset()
          || !comparable(previous, progress, consumer.observedAt(), sameTopic)) {
        return false;
      }
      final var partition = Partition.observe(consumer.component(), progress, consumer.observedAt(),
          sameTopic && valid ? previous : null);
      if (updated.putIfAbsent(coordinate, partition) != null) {
        return false;
      }
    }
    return true;
  }

  private boolean comparable(Partition previous, ConsumerPartitionProgress progress,
      Instant observedAt, boolean sameTopic) {
    if (previous == null) {
      return true;
    }
    if (observedAt.isBefore(previous.observedAt())
        || ((!valid || !sameTopic) && !observedAt.isAfter(previous.observedAt()))) {
      return false;
    }
    return !sameTopic || (progress.committedOffset() >= previous.progress().committedOffset()
        && progress.endOffset() >= previous.progress().endOffset()
        && (!observedAt.equals(previous.observedAt()) || progress.equals(previous.progress())));
  }

  boolean trustedAt(Instant now) {
    return valid && lastAccepted.values().stream().allMatch(p -> fresh(p.observedAt(), now));
  }

  Snapshot snapshot(Instant now) {
    return trustedAt(now) ? acceptedSnapshot : UNTRUSTED;
  }

  void invalidate() {
    // Retain the last proven cursor and sample time across failed observations.
    valid = false;
    acceptedSnapshot = UNTRUSTED;
  }

  private boolean fresh(Instant sample, Instant now) {
    return !sample.isAfter(now) && Duration.between(sample, now).compareTo(sourceValidity) <= 0;
  }

  private record Coordinate(CriticalConsumer component, int partitionId) {}

  record Partition(CriticalConsumer component, ConsumerPartitionProgress progress,
      Instant observedAt, Optional<Window> backlog) {
    private static Partition observe(CriticalConsumer component, ConsumerPartitionProgress progress,
        Instant observedAt, Partition previous) {
      final Optional<Window> window;
      if (progress.committedOffset() == progress.endOffset()) {
        window = Optional.empty();
      } else if (previous != null && previous.backlog().isPresent()) {
        final var prior = previous.backlog().orElseThrow();
        window = Optional.of(new Window(prior.firstObservedAt(),
            progress.committedOffset() > previous.progress().committedOffset()
                ? observedAt : prior.lastAdvanceOrStart()));
      } else {
        window = Optional.of(new Window(observedAt, observedAt));
      }
      return new Partition(component, progress, observedAt, window);
    }
  }

  /** Observed backlog duration is distinct from oldest pending-record age. */
  record Window(Instant firstObservedAt, Instant lastAdvanceOrStart) {}

  record Snapshot(boolean trusted, List<Partition> partitions) {
    Snapshot {
      partitions = List.copyOf(partitions);
    }
  }
}
