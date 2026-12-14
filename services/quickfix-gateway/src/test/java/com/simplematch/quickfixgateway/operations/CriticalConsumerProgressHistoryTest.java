package com.simplematch.quickfixgateway.operations;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class CriticalConsumerProgressHistoryTest {
  private static final Instant START = Instant.parse("2026-08-11T01:00:00Z");
  private static final String TOPIC = "events";

  @ParameterizedTest
  @EnumSource(WindowEnd.class)
  void lostWindowCannotInventContinuityButRetainsCursorBaseline(WindowEnd windowEnd) {
    final var history = new CriticalConsumerProgressHistory(1, Duration.ofSeconds(5));
    history.observe(TOPIC, consumers(START, 500, 510), START);
    final Instant fresh = START.plusSeconds(60);
    if (windowEnd == WindowEnd.INVALIDATION) {
      history.invalidate();
    } else if (windowEnd == WindowEnd.EXPIRY_WITH_READ) {
      assertThat(history.snapshot(fresh).trusted()).isFalse();
    }

    history.observe(TOPIC, consumers(fresh, 501, 510), fresh);
    final var snapshot = history.snapshot(fresh);
    assertThat(snapshot.trusted()).isTrue();
    assertThat(snapshot.partitions()).allSatisfy(partition ->
        assertThat(partition.backlog()).contains(
            new CriticalConsumerProgressHistory.Window(fresh, fresh)));

    history.invalidate();
    final Instant next = fresh.plusSeconds(1);
    history.observe(TOPIC, consumers(next, 500, 510), next);
    assertThat(history.snapshot(next).trusted()).isFalse();
  }

  @Test
  void expiredCompleteSnapshotCannotRecoverWithOneReplayedStillFreshConsumer() {
    final var history = new CriticalConsumerProgressHistory(1, Duration.ofSeconds(5));
    final Instant laterSample = START.plusSeconds(4);
    final List<CriticalConsumerStatus> original = consumers(START, 500, 510).stream()
        .map(consumer -> consumer.component() == CriticalConsumer.ACCOUNT
            ? withTime(consumer, laterSample) : consumer).toList();
    history.observe(TOPIC, original, laterSample);
    assertThat(history.snapshot(laterSample).trusted()).isTrue();

    final Instant now = START.plusSeconds(6);
    final var partial = original.stream()
        .map(consumer -> consumer.component() == CriticalConsumer.ACCOUNT
            ? consumer : withTime(consumer, now)).toList();
    history.observe(TOPIC, partial, now);
    assertThat(history.snapshot(now).trusted()).isFalse();

    history.observe(TOPIC, consumers(now, 501, 510), now);
    assertThat(history.snapshot(now).trusted()).isTrue();
  }

  private static List<CriticalConsumerStatus> consumers(Instant time, long committed, long end) {
    return Arrays.stream(CriticalConsumer.values())
        .map(component -> new CriticalConsumerStatus(component, OperationalComponentState.READY,
            List.of(new ConsumerPartitionProgress(0, committed, end, Optional.empty())),
            time, "READY")).toList();
  }

  private static CriticalConsumerStatus withTime(CriticalConsumerStatus source, Instant time) {
    return new CriticalConsumerStatus(source.component(), source.state(),
        source.partitionProgress(), time, source.reason());
  }

  private enum WindowEnd {
    INVALIDATION, EXPIRY_WITH_READ, EXPIRY_WITHOUT_READ
  }
}
