package com.simplematch.config.delivery;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class CriticalConsumerOperationalStatusProviderTest {
  private static final Instant NOW = Instant.parse("2026-10-05T01:00:00Z");

  @Test
  void preservesQuarantineWithoutVerifiedMatchingTransport() {
    final MutableQuarantineStore store = new MutableQuarantineStore();
    store.positions = List.of(new DeliveryPosition("matching.events", 3, 17));
    final CriticalConsumerOperationalStatusProvider provider =
        new CriticalConsumerOperationalStatusProvider(
            "persistence-matching-events", store,
            Clock.fixed(NOW, ZoneOffset.UTC), Optional::empty);

    assertThat(provider.current(ignored -> Map.of(0, 12L)))
        .satisfies(status -> {
          assertThat(status.quarantined()).isTrue();
          assertThat(status.sourceTopicId()).isNull();
          assertThat(status.committedOffsets()).isEmpty();
          assertThat(status.oldestUnprocessedAgeMillis()).isEmpty();
        });
  }

  @Test
  void reportsDurableOpenQuarantineAtRequestTime() {
    final MutableQuarantineStore store = new MutableQuarantineStore();
    final var progress = new AtomicReference<>(Optional.of(
        new MatchingReadProgress("source-topic-id", Map.of(0, 4L, 1, 0L))));
    final CriticalConsumerOperationalStatusProvider provider =
        new CriticalConsumerOperationalStatusProvider(
            "persistence-matching-events", store, Clock.fixed(NOW, ZoneOffset.UTC),
            progress::get);

    assertThat(provider.current(ignored -> Map.of(0, 12L)))
        .isEqualTo(
            new CriticalConsumerOperationalStatus(
                false, Map.of(0, 4L, 1, 0L), Map.of(0, 12L), NOW, "source-topic-id"));

    store.positions = List.of(new DeliveryPosition("matching.events", 3, 17));

    progress.set(Optional.of(new MatchingReadProgress("source-topic-id", Map.of(0, 5L, 1, 0L))));
    assertThat(provider.current(ignored -> Map.of()))
        .isEqualTo(
            new CriticalConsumerOperationalStatus(
                true, Map.of(0, 5L, 1, 0L), Map.of(), NOW, "source-topic-id"));

    progress.set(Optional.empty());
    assertThat(provider.current(ignored -> Map.of()).quarantined()).isTrue();
  }

  @Test
  void pendingAgeExcludesDurablyCompletedWorkAndRebasesAfterUncertainAck() {
    final var tracker = new CriticalConsumerProgressTracker(Clock.fixed(NOW, ZoneOffset.UTC));
    tracker.recordPending(0, 1L, NOW.minusMillis(100).toEpochMilli(), 0L);
    assertThat(tracker.oldestUnprocessedAgeMillis(Map.of(0, 0L))).containsEntry(0, 100L);
    assertThat(tracker.oldestUnprocessedAgeMillis(Map.of(0, 2L))).isEmpty();
    tracker.recordPending(0, 4L, NOW.minusMillis(20).toEpochMilli(), 2L);
    assertThat(tracker.oldestUnprocessedAgeMillis(Map.of(0, 2L))).containsEntry(0, 20L);
  }

  private static final class MutableQuarantineStore implements QuarantineStore {
    private List<DeliveryPosition> positions = List.of();

    @Override
    public void save(QuarantineEvidence evidence) {}

    @Override
    public List<DeliveryPosition> loadOpenPositions(String consumerName) {
      return positions;
    }

    @Override
    public void markRecovered(DeliveryPosition position, long recoveredAtUnixMs) {}
  }
}
