package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import org.junit.jupiter.api.Test;

class KubernetesMarketDataPressureTest {
  private static final String SLOT = "market_data_projection_outbox";

  @Test
  void publicationSourceHashMustMatchIndependentMatchingKafkaObservation() {
    final var observed = new KubernetesMarketDataPressureProof.Source(
        "01".repeat(32), "ab".repeat(32));
    KubernetesMarketDataPressureProof.requireSourceHash(observed, "ab".repeat(32));
    assertThrows(AssertionError.class,
        () -> KubernetesMarketDataPressureProof.requireSourceHash(observed, "cd".repeat(32)));
    assertThrows(AssertionError.class,
        () -> KubernetesMarketDataPressureProof.requireSourceHash(observed, ""));
    assertEquals("01".repeat(32), observed.eventId());
  }

  @Test
  void malformedPresentMatchingEventIdIsInvalidRatherThanMissing() {
    final var failure = assertThrows(AssertionError.class,
        () -> new KubernetesMarketDataPressureProof.Source("not-hex", "ab".repeat(32)));
    org.junit.jupiter.api.Assertions.assertTrue(failure.getMessage().contains("invalid"),
        failure.getMessage());
  }

  @Test
  void malformedPresentMatchingPayloadHashIsInvalidRatherThanMissing() {
    final var failure = assertThrows(AssertionError.class,
        () -> new KubernetesMarketDataPressureProof.Source("ab".repeat(32), "not-hex"));
    org.junit.jupiter.api.Assertions.assertTrue(failure.getMessage().contains("invalid"),
        failure.getMessage());
  }

  @Test
  void interruptedWorkMustIncreaseRetentionAndCommittedIntentsWithoutMovingCheckpoint() {
    final var before = sample(100, 2, oldSlot(50, 40, "0/32"));
    KubernetesMarketDataPressureProof.requireInterrupted(
        before, sample(200, 3, oldSlot(150, 140, "0/32")));
    assertThrows(
        AssertionError.class,
        () ->
            KubernetesMarketDataPressureProof.requireInterrupted(
                before, sample(200, 2, oldSlot(150, 140, "0/32"))));
    assertThrows(
        AssertionError.class,
        () ->
            KubernetesMarketDataPressureProof.requireInterrupted(
                before, sample(200, 3, oldSlot(149, 139, "0/33"))));
  }

  @Test
  void protectedCriticalWorkMustNotCreateProjectionIntentsOrRecreateRetiredSlot() {
    final var before = sample(100, 3);
    KubernetesMarketDataPressureProof.requireProtected(before, sample(200, 3));
    assertThrows(
        AssertionError.class,
        () -> KubernetesMarketDataPressureProof.requireProtected(before, sample(200, 4)));
    assertThrows(
        AssertionError.class,
        () ->
            KubernetesMarketDataPressureProof.requireProtected(
                before, sample(200, 3, oldSlot(50, 40, "0/32"))));
    assertThrows(
        AssertionError.class,
        () -> KubernetesMarketDataPressureProof.requireProtected(before, sample(100, 3)));
  }

  @Test
  void stoppedButInvalidatedCaptureCannotCertifyRetention() {
    final var before = sample(100, 2, oldSlot(50, 40, "0/32"));
    final var invalidated =
        new KubernetesMarketDataPressureResources.SlotFact(
            SLOT, false, "0/32", "0/3C", 150L, 140L, "lost", "wal_removed");
    assertThrows(
        AssertionError.class,
        () ->
            KubernetesMarketDataPressureProof.requireInterrupted(
                before, sample(200, 3, invalidated)));
  }

  private static KubernetesMarketDataPressureResources.Sample sample(
      long wal, long rows, KubernetesMarketDataPressureResources.SlotFact... slots) {
    return new KubernetesMarketDataPressureResources.Sample(
        "before",
        "after",
        new KubernetesMarketDataPressureResources.Storage(wal, 64, 64, 32, 1024),
        64,
        8,
        rows,
        List.of(slots),
        List.of());
  }

  private static KubernetesMarketDataPressureResources.SlotFact oldSlot(
      long restartLag, long confirmedLag, String restartLsn) {
    return new KubernetesMarketDataPressureResources.SlotFact(
        SLOT, false, restartLsn, "0/3C", restartLag, confirmedLag, "reserved", null);
  }
}
