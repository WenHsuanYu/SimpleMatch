package com.simplematch.config.delivery;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.composite.CompositeMeterRegistry;
import java.time.Clock;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Supplier;

/** Enforces bounded in-place retry and durable partition quarantine for critical consumers. */
public final class CriticalDeliveryController {
  private static final MeterRegistry NOOP_REGISTRY = new CompositeMeterRegistry();

  private final RetryPolicy policy;
  private final Clock clock;
  private final QuarantineStore quarantineStore;
  private final MeterRegistry meterRegistry;
  private final Map<DeliveryPosition.TopicPartition, FailureState> failures = new HashMap<>();
  private final Map<DeliveryPosition.TopicPartition, Long> pausedOffsets = new HashMap<>();

  /** Immutable retry and quarantine policy for one critical consumer. */
  public record RetryPolicy(
      String consumerName, int maximumAttempts, String recoveryInstructions) {
    /** Validates the retry and operator-recovery contract before construction. */
    public RetryPolicy {
      if (consumerName == null || consumerName.isBlank()) {
        throw new IllegalArgumentException("consumer name must not be blank");
      }
      if (maximumAttempts <= 0) {
        throw new IllegalArgumentException("maximum attempts must be positive");
      }
      if (recoveryInstructions == null || recoveryInstructions.isBlank()) {
        throw new IllegalArgumentException("recovery instructions must not be blank");
      }
    }
  }

  /** Creates a delivery controller with a no-op meter registry. */
  public CriticalDeliveryController(
      RetryPolicy policy, Clock clock, QuarantineStore quarantineStore) {
    this(policy, clock, quarantineStore, NOOP_REGISTRY);
  }

  /** Creates a delivery controller with explicit retry, quarantine, and metrics dependencies. */
  public CriticalDeliveryController(
      RetryPolicy policy,
      Clock clock,
      QuarantineStore quarantineStore,
      MeterRegistry meterRegistry) {
    this.policy = Objects.requireNonNull(policy, "retry policy");
    this.clock = Objects.requireNonNull(clock, "clock");
    this.quarantineStore = Objects.requireNonNull(quarantineStore, "quarantine store");
    this.meterRegistry = Objects.requireNonNull(meterRegistry, "meter registry");
  }

  /** Restores previously quarantined partition offsets on startup. */
  public synchronized void restoreQuarantines(List<DeliveryPosition> positions) {
    Objects.requireNonNull(positions, "quarantine positions");
    for (DeliveryPosition position : positions) {
      final DeliveryPosition safePosition = Objects.requireNonNull(position, "quarantine position");
      pausedOffsets.merge(safePosition.topicPartition(), safePosition.offset(), Math::min);
    }
  }

  /** Loads and restores all currently open durable quarantines for this consumer. */
  public synchronized List<DeliveryPosition> restoreOpenQuarantines() {
    final List<DeliveryPosition> openPositions =
        List.copyOf(quarantineStore.loadOpenPositions(policy.consumerName()));
    restoreQuarantines(openPositions);
    return openPositions;
  }

  /** Creates an operational status provider backed by this controller's durable quarantine store. */
  public CriticalConsumerOperationalStatusProvider operationalStatusProvider(
      Supplier<Optional<MatchingReadProgress>> verifiedProgress) {
    return new CriticalConsumerOperationalStatusProvider(
        policy.consumerName(), quarantineStore, clock, verifiedProgress);
  }

  /** Records successful delivery and determines whether the offset may commit. */
  public synchronized DeliveryDecision onSuccess(DeliveryRecord record) {
    Objects.requireNonNull(record, "delivery record");
    final Long pausedOffset = pausedOffsets.get(record.position().topicPartition());
    if (pausedOffset != null && pausedOffset <= record.position().offset()) {
      return DeliveryDecision.BLOCKED;
    }
    final FailureState failure = failures.get(record.position().topicPartition());
    if (failure != null
        && failure.failedOffset != null
        && failure.failedOffset.longValue() != record.position().offset()) {
      return DeliveryDecision.BLOCKED;
    }
    failures.remove(record.position().topicPartition());
    return DeliveryDecision.COMMIT;
  }

  /** Records a delivery failure and transitions to retry or durable quarantine. */
  public synchronized DeliveryDecision onFailure(DeliveryRecord record, Throwable failure) {
    Objects.requireNonNull(record, "delivery record");
    Objects.requireNonNull(failure, "delivery failure");
    final DeliveryPosition.TopicPartition topicPartition = record.position().topicPartition();
    final Long pausedOffset = pausedOffsets.get(topicPartition);
    if (pausedOffset != null && pausedOffset <= record.position().offset()) {
      return DeliveryDecision.BLOCKED;
    }

    final FailureState state =
        failures.computeIfAbsent(topicPartition, ignored -> new FailureState());
    if (state.failedOffset == null) {
      state.failedOffset = record.position().offset();
    }
    if (state.failedOffset.longValue() != record.position().offset()) {
      return DeliveryDecision.BLOCKED;
    }

    state.attempts.add(
        new RetryAttempt(state.attempts.size() + 1, clock.instant(), failureMessage(failure)));
    if (state.attempts.size() < policy.maximumAttempts()) {
      increment(DeliveryMetric.RETRY, record.position());
      return DeliveryDecision.RETRY_IN_PLACE;
    }

    final QuarantineEvidence evidence =
        new QuarantineEvidence(
            policy.consumerName(),
            record,
            state.attempts,
            failureMessage(failure),
            policy.recoveryInstructions(),
            clock.instant());
    quarantineStore.save(evidence);
    increment(DeliveryMetric.QUARANTINE, record.position());
    pausedOffsets.put(topicPartition, record.position().offset());
    return DeliveryDecision.QUARANTINED;
  }

  /** Records an already-applied duplicate delivery event. */
  public synchronized void recordDuplicate(DeliveryRecord record) {
    Objects.requireNonNull(record, "delivery record");
    increment(DeliveryMetric.DUPLICATE, record.position());
  }

  /** Returns whether the given topic-partition is currently quarantined. */
  public synchronized boolean isPaused(DeliveryPosition.TopicPartition topicPartition) {
    return pausedOffsets.containsKey(topicPartition);
  }

  /** Returns the earliest quarantined offset for the given topic-partition. */
  public synchronized OptionalLong pausedOffset(DeliveryPosition.TopicPartition topicPartition) {
    final Long offset = pausedOffsets.get(topicPartition);
    return offset == null ? OptionalLong.empty() : OptionalLong.of(offset);
  }

  /** Returns the earliest offset currently blocking progress on the given topic-partition. */
  public synchronized OptionalLong blockingOffset(DeliveryPosition.TopicPartition topicPartition) {
    Objects.requireNonNull(topicPartition, "topic partition");
    final Long paused = pausedOffsets.get(topicPartition);
    final FailureState failure = failures.get(topicPartition);
    final Long failed = failure == null ? null : failure.failedOffset;
    if (paused == null) {
      return failed == null ? OptionalLong.empty() : OptionalLong.of(failed);
    }
    return OptionalLong.of(failed == null ? paused : Math.min(paused, failed));
  }

  private void increment(DeliveryMetric metric, DeliveryPosition position) {
    Counter.builder("simplematch.delivery.events")
        .description("Delivery policy outcomes")
        .tag("metric", metric.name().toLowerCase(Locale.ROOT))
        .tag("component", policy.consumerName())
        .tag("topic", position.topic())
        .tag("partition", Integer.toString(position.partition()))
        .register(meterRegistry)
        .increment();
  }

  private static String failureMessage(Throwable failure) {
    final String message = failure.getMessage();
    return message == null || message.isBlank() ? failure.getClass().getSimpleName() : message;
  }

  private static final class FailureState {
    private Long failedOffset;
    private final List<RetryAttempt> attempts = new ArrayList<>();
  }
}
