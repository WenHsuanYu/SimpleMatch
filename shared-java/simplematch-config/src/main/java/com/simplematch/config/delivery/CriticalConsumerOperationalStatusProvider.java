package com.simplematch.config.delivery;

import java.time.Clock;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;

/** Reads current quarantine state from its service-owned durable store. */
public final class CriticalConsumerOperationalStatusProvider {
  private final String consumerName;
  private final QuarantineStore quarantineStore;
  private final Clock clock;
  private final Supplier<Optional<MatchingReadProgress>> verifiedProgress;

  /** Creates a provider for one named critical consumer. */
  public CriticalConsumerOperationalStatusProvider(
      String consumerName, QuarantineStore quarantineStore, Clock clock,
      Supplier<Optional<MatchingReadProgress>> verifiedProgress) {
    if (consumerName == null || consumerName.isBlank()) {
      throw new IllegalArgumentException("consumerName must not be blank");
    }
    this.consumerName = consumerName;
    this.quarantineStore = Objects.requireNonNull(quarantineStore, "quarantineStore");
    this.clock = Objects.requireNonNull(clock, "clock");
    this.verifiedProgress = Objects.requireNonNull(verifiedProgress, "verifiedProgress");
  }

  /** Reads durable quarantine before sampling current verified read authority. */
  public CriticalConsumerOperationalStatus current(
      Function<Map<Integer, Long>, Map<Integer, Long>> pendingAges) {
    // Timestamp the beginning of the independent source sample, not its completion.
    // A slow store/progress read must not make an old state appear freshly observed.
    final var observedAt = clock.instant();
    final boolean quarantined = !quarantineStore.loadOpenPositions(consumerName).isEmpty();
    final var progress = verifiedProgress.get();
    if (progress.isEmpty()) {
      return new CriticalConsumerOperationalStatus(
          quarantined, Map.of(), Map.of(), observedAt, null);
    }
    final var verified = progress.orElseThrow();
    return new CriticalConsumerOperationalStatus(
        quarantined, verified.durableNextOffsets(),
        pendingAges.apply(verified.durableNextOffsets()), observedAt,
        verified.sourceTopicId());
  }
}
