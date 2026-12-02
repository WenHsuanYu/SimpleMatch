package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;

class KubernetesMarketDataPressureResourcesTest {
  @Test
  void rejectsNextWorkWhenRemainingDiagnosticCapacityCannotCoverAllowance() {
    final var initial = storage(0, 0, 0, 1000);
    final var policy = new KubernetesMarketDataPressureResources.Policy(100, 20, 30);
    assertTrue(policy.admits(initial, storage(70, 0, 0, 1000)));
    assertFalse(policy.admits(initial, storage(71, 0, 0, 1000)));
    assertFalse(policy.admits(initial, storage(0, 0, 0, 50)));
  }

  @Test
  void rejectsObservedGrowthThatExceedsIntervalAllowanceOrCriticalReserve() {
    final var initial = storage(0, 0, 0, 1000);
    final var policy = new KubernetesMarketDataPressureResources.Policy(100, 20, 30);
    assertTrue(policy.within(initial, initial, storage(25, 0, 0, 975)));
    assertFalse(policy.within(initial, initial, storage(31, 0, 0, 969)));
    assertFalse(policy.within(initial, initial, storage(0, 20, 11, 1000)));
    assertFalse(policy.within(initial, storage(80, 0, 0, 1000), storage(101, 0, 0, 1000)));
    assertFalse(policy.within(initial, initial, storage(0, 0, 0, 20)));
  }

  @Test
  void rejectsRegressedWalPositionInsteadOfTreatingItAsZeroGrowth() {
    final var initial = storage(100, 0, 0, 1000);
    final var policy = new KubernetesMarketDataPressureResources.Policy(100, 20, 30);
    assertFalse(policy.admits(initial, storage(99, 0, 0, 1000)));
    assertFalse(policy.within(initial, storage(120, 0, 0, 1000), storage(119, 0, 0, 1000)));
  }

  @Test
  void calibratesWarningAndActionEvenWhenAllocatedOutboxHasNotGrown() {
    final var baseline = sample(100, 2, 1000);
    final var warning = sample(200, 10, 1000);
    final var budget =
        KubernetesMarketDataPressureResources.Budget.measured(
            baseline, baseline, baseline, warning);
    assertEquals(KubernetesMarketDataPressureResources.Decision.CONTINUE, budget.assess(baseline));
    assertEquals(KubernetesMarketDataPressureResources.Decision.WARN, budget.assess(warning));
    assertEquals(
        KubernetesMarketDataPressureResources.Decision.PROTECT,
        budget.assess(sample(300, 18, 1000)));
    assertEquals(
        KubernetesMarketDataPressureResources.Decision.PROTECT, budget.assess(sample(100, 2, 1)));
    assertEquals(128, budget.reserveBytes());
    assertEquals(164, budget.nextIntervalBytes());
  }

  @Test
  void overlappingSlotRetentionUsesOldestRestartInsteadOfSumming() {
    final var sample = sample(100, 2, 1000);
    assertEquals(150, sample.oldestRestartLagBytes());
  }

  private static KubernetesMarketDataPressureResources.Sample sample(
      long retained, long rows, long available) {
    final var slots =
        List.of(
            new KubernetesMarketDataPressureResources.SlotFact(
                "market_data_projection_outbox",
                false,
                "0/1",
                "0/1",
                retained,
                retained,
                "reserved",
                null),
            new KubernetesMarketDataPressureResources.SlotFact(
                "risk_service_outbox", true, "0/1", "0/1", 150L, 100L, "reserved", null));
    return new KubernetesMarketDataPressureResources.Sample(
        "before", "after", storage(retained, 64, 32, available), 64, 8, rows, slots, List.of());
  }

  private static KubernetesMarketDataPressureResources.Storage storage(
      long position, long allocated, long relation, long available) {
    return new KubernetesMarketDataPressureResources.Storage(
        position, allocated, allocated, relation, available);
  }
}
