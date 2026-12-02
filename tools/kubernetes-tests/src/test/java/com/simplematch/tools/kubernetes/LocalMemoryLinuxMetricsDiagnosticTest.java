package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

/** Checks that absent and malformed Linux memory counters remain distinct errors. */
class LocalMemoryLinuxMetricsDiagnosticTest {
  @Test
  void rejectsNonnumericPresentCounterAsInvalidRatherThanMissing() {
    final var failure = assertThrows(IllegalStateException.class,
        () -> LocalMemoryLinuxMetrics.parseCgroup("not-a-number", "1", "2", "oom_kill 0"));
    assertTrue(failure.getMessage().contains("Invalid"), failure.getMessage());
  }

  @Test
  void rejectsAbsentCounterWithoutCallingItMalformed() {
    final var failure = assertThrows(IllegalStateException.class,
        () -> LocalMemoryLinuxMetrics.parseCgroup("", "1", "2", "oom_kill 0"));
    assertEquals("Missing unsigned memory counter", failure.getMessage());
  }
}
