package com.simplematch.config.delivery;

import static org.assertj.core.api.Assertions.assertThat;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class CriticalDeliveryControllerTest {
  private static final Instant NOW = Instant.parse("2026-08-04T00:00:00Z");

  @Test
  void retriesSameOffsetAndQuarantinesOnlyThatPartition() {
    final RecordingQuarantineStore store = new RecordingQuarantineStore();
    final CriticalDeliveryController controller = controller(store, 2);
    final DeliveryRecord failed = record("event-1", "orders", 3, 10);
    final DeliveryRecord later = record("event-2", "orders", 3, 11);
    final DeliveryRecord otherPartition = record("event-3", "orders", 4, 0);

    assertThat(controller.onFailure(failed, new IllegalStateException("first")))
        .isEqualTo(DeliveryDecision.RETRY_IN_PLACE);
    assertThat(controller.onSuccess(later)).isEqualTo(DeliveryDecision.BLOCKED);
    assertThat(controller.onFailure(failed, new IllegalStateException("second")))
        .isEqualTo(DeliveryDecision.QUARANTINED);
    assertThat(controller.onSuccess(later)).isEqualTo(DeliveryDecision.BLOCKED);
    assertThat(controller.onSuccess(otherPartition)).isEqualTo(DeliveryDecision.COMMIT);
    assertThat(store.evidence).singleElement().satisfies(evidence -> {
      assertThat(evidence.record().position().offset()).isEqualTo(10);
      assertThat(evidence.retryHistory()).hasSize(2);
      assertThat(evidence.recoveryInstructions()).contains("same");
    });
  }

  @Test
  void successfulInPlaceRetryCommitsFailedOffsetAndUnblocksFollowingRecords() {
    final RecordingQuarantineStore store = new RecordingQuarantineStore();
    final CriticalDeliveryController controller = controller(store, 3);
    final DeliveryRecord failed = record("event-1", "orders", 0, 10);
    final DeliveryRecord next = record("event-2", "orders", 0, 11);

    assertThat(controller.onFailure(failed, new IllegalStateException("temporary")))
        .isEqualTo(DeliveryDecision.RETRY_IN_PLACE);
    assertThat(controller.blockingOffset(failed.position().topicPartition()))
        .hasValue(10L);
    assertThat(controller.onSuccess(next)).isEqualTo(DeliveryDecision.BLOCKED);
    assertThat(controller.onSuccess(failed)).isEqualTo(DeliveryDecision.COMMIT);
    assertThat(controller.blockingOffset(failed.position().topicPartition())).isEmpty();
    assertThat(controller.onSuccess(next)).isEqualTo(DeliveryDecision.COMMIT);
    assertThat(store.evidence).isEmpty();
  }

  @Test
  void recordsRetryQuarantineAndDuplicateMetricsWithoutChangingDeliveryPolicy() {
    final RecordingQuarantineStore store = new RecordingQuarantineStore();
    final var registry = new SimpleMeterRegistry();
    try {
      final CriticalDeliveryController controller =
          new CriticalDeliveryController(
              new CriticalDeliveryController.RetryPolicy(
                  "risk-cdc-delivery",
                  2,
                  "Correct the policy, then resume the same partition and offset."),
              Clock.fixed(NOW, ZoneOffset.UTC),
              store,
              registry);
      final DeliveryRecord record = record("event-1", "policy", 0, 7);

      assertThat(controller.onFailure(record, new IllegalStateException("first")))
          .isEqualTo(DeliveryDecision.RETRY_IN_PLACE);
      assertThat(controller.onFailure(record, new IllegalStateException("second")))
          .isEqualTo(DeliveryDecision.QUARANTINED);
      controller.recordDuplicate(record);

      for (String metric : List.of("retry", "quarantine", "duplicate")) {
        assertThat(registry.get("simplematch.delivery.events")
            .tags("metric", metric, "component", "risk-cdc-delivery",
                "topic", "policy", "partition", "0").counter().count()).isEqualTo(1.0);
      }
    } finally {
      registry.close();
    }
  }

  private CriticalDeliveryController controller(RecordingQuarantineStore store, int attempts) {
    return new CriticalDeliveryController(
        new CriticalDeliveryController.RetryPolicy(
            "risk-cdc-delivery",
            attempts,
            "Correct the policy, then resume the same partition and offset."),
        Clock.fixed(NOW, ZoneOffset.UTC),
        store);
  }

  private DeliveryRecord record(String eventId, String topic, int partition, long offset) {
    return new DeliveryRecord(
        eventId, new DeliveryPosition(topic, partition, offset), new byte[] {1});
  }

  private static final class RecordingQuarantineStore implements QuarantineStore {
    private final List<QuarantineEvidence> evidence = new ArrayList<>();

    @Override
    public void save(QuarantineEvidence evidence) {
      this.evidence.add(evidence);
    }

    @Override
    public void markRecovered(String consumerName, DeliveryPosition position,
        long recoveredAtUnixMs) {}
  }
}
