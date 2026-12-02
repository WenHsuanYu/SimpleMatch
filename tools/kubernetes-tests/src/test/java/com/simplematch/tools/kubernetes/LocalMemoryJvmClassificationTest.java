package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

/** A Java helper must never escape required JVM diagnostics through its Pod label. */
class LocalMemoryJvmClassificationTest {
  @Test
  void requiresJvmEvidenceForBothDynamicPublishersAndVerifierButNotNativeBarrier() {
    assertTrue(LocalMemoryContainerInventory.requiresJvmEvidence("query-paused-account-events-v2"));
    assertTrue(LocalMemoryContainerInventory.requiresJvmEvidence("query-paused-account-events-v3"));
    assertTrue(LocalMemoryContainerInventory.requiresJvmEvidence("risk-matching-e2e-verifier"));
    assertTrue(LocalMemoryContainerInventory.requiresJvmEvidence("account-service-flyway"));
    assertTrue(LocalMemoryContainerInventory.requiresJvmEvidence("market-data-projection-flyway"));
    assertTrue(LocalMemoryContainerInventory.requiresJvmEvidence("unified-market-data"));
    assertTrue(LocalMemoryContainerInventory.requiresJvmEvidence("kafka"));
    assertFalse(LocalMemoryContainerInventory.requiresJvmEvidence("market-data-connect"));
    assertFalse(LocalMemoryContainerInventory.requiresJvmEvidence("marketdata-streamer"));
    assertFalse(LocalMemoryContainerInventory.requiresJvmEvidence("matching-open-barrier"));
    assertFalse(LocalMemoryContainerInventory.requiresJvmEvidence("matching"));
    assertFalse(LocalMemoryContainerInventory.requiresJvmEvidence("unrecognized-flyway"));
  }
}
