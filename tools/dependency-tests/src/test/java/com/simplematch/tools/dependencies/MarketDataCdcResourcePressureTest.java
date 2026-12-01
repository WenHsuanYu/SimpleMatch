package com.simplematch.tools.dependencies;

import static com.simplematch.tools.dependencies.MarketDataCdcPublication.SLOT;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class MarketDataCdcResourcePressureTest {
  @Test
  void unchangedAllocatedOutboxDoesNotWarnAtBaseline() {
    final var baseline = sample(100, 2, 1_000_000_000L);
    final var first = sample(200, 10, 1_000_000_000L);
    final var budget = MarketDataCdcResourcePressure.Budget.measured(
        baseline, first, baseline, first, 16_777_216L, 8192L);

    assertEquals(MarketDataCdcResourcePressure.Decision.CONTINUE, budget.assess(baseline));
    assertEquals(MarketDataCdcResourcePressure.Decision.WARN, budget.assess(first));
    assertEquals(MarketDataCdcResourcePressure.Decision.PROTECT,
        budget.assess(sample(300, 18, 1_000_000_000L)));
    assertEquals(MarketDataCdcResourcePressure.Decision.PROTECT,
        budget.assess(sample(100, 2, 1L)));
  }

  @Test
  void prospectiveStorageGuardRejectsInsufficientHeadroomAndExcessGrowth() {
    final var policy = new MarketDataCdcStorageGuard.Policy(100, 20, 30);
    final var initial = storage(0, 0, 0, 1000);
    assertTrue(policy.admits(initial, storage(70, 0, 0, 1000)));
    assertFalse(policy.admits(initial, storage(71, 0, 0, 1000)));
    assertFalse(policy.admits(initial, storage(0, 0, 0, 50)));
    assertTrue(policy.within(initial, initial, storage(25, 0, 0, 975)));
    assertFalse(policy.within(initial, initial, storage(31, 0, 0, 969)));
    assertFalse(policy.within(initial, initial, storage(0, 20, 11, 1000)));
    assertFalse(policy.within(initial, initial, storage(0, 0, 0, 20)));
  }

  @Test
  void unattributedSharedDiskDecreaseDoesNotCountAsRunOwnedWalGrowth() {
    final var policy = new MarketDataCdcStorageGuard.Policy(
        268_435_456L, 33_555_536L, 16_850_944L);
    final var before = storage(32_326_320L, 16_789_504L, 49_152L, 162_804_088_832L);
    // Historical failing diagnostic: PostgreSQL WAL moved 1,120 bytes, while
    // shared-filesystem free space fell by another 50 MiB without attribution.
    final var after = storage(32_327_440L, 16_789_504L, 49_152L, 162_751_283_200L);
    assertEquals(1_120L, after.growthFrom(before));
    assertTrue(policy.within(before, before, after));
    assertFalse(policy.within(before, before,
        storage(32_327_440L, 16_789_504L, 49_152L, 33_555_536L)));
    assertFalse(policy.within(before, before,
        storage(32_326_320L + 16_850_945L, 16_789_504L, 49_152L, 162_804_088_832L)));
  }

  private static MarketDataCdcStorageGuard.Storage storage(
      long position, long allocated, long relation, long free) {
    return new MarketDataCdcStorageGuard.Storage(position, allocated, allocated, relation, free);
  }

  private static MarketDataCdcResourcePressure.Sample sample(long retained, long rows, long free) {
    return new MarketDataCdcResourcePressure.Sample("fixture", retained, 16_777_216L,
        free, rows, 49_152L, 0,
        List.of(new MarketDataCdcResourcePressure.SlotFact(SLOT, false, "segment", retained,
            retained, "reserved", "0/1", "0/1")), List.of(), Map.of());
  }
}
