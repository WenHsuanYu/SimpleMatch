package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Ensures missing or ambiguous cgroup observations cannot certify Local memory usage. */
class LocalMemoryEvidenceTest {
  @Test
  void completeKernelMemoryEvidenceDoesNotRequireJdkDiagnosticTools() {
    assertEquals("MEASURED", LocalMemoryEvidence.classify(List.of(container("MEASURED", true))));
  }

  @Test
  void legacyMemoryReportKeepsDisabledJvmDiagnosticsField() {
    final JsonNode report = new ObjectMapper().valueToTree(container("MEASURED", true));
    assertEquals("NOT_APPLICABLE", report.path("jvmStatus").asText("MISSING"),
        "Disabling JVM probes must not remove the original memory report field");
  }

  @Test
  void missingOrUnverifiedKernelMemoryEvidenceCannotPass() {
    assertThrows(IllegalStateException.class, () -> LocalMemoryEvidence.classify(
        List.of()));
    assertThrows(IllegalStateException.class, () -> LocalMemoryEvidence.classify(
        List.of(container("MEASURED", false))));
    assertThrows(IllegalStateException.class, () -> LocalMemoryEvidence.classify(
        List.of(container("UNVERIFIED", true))));
    assertThrows(IllegalStateException.class, () -> LocalMemoryEvidence.classify(
        List.of(container("MEASURED", true), container("UNVERIFIED", true))));
  }

  private static LocalMemoryEvidence.ContainerMemory container(
      String status, boolean measuredCore) {
    return new LocalMemoryEvidence.ContainerMemory(
        "kafka-0", "pod-uid", "worker", "kafka", "containerd://abc", status, "",
        measuredCore ? new LocalMemoryEvidence.CgroupMemory(10, 20, 30, 0, 0) : null,
        measuredCore ? new LocalMemoryEvidence.ProcessMemory(10, 20) : null,
        "NOT_APPLICABLE", "", "");
  }

  @Test
  void criInspectOptionsPrecedeContainerIdForKindContainerd() {
    assertArrayEquals(new String[] {"crictl", "inspect", "-o", "json", "abc123"},
        LocalMemoryCriCommand.inspect("abc123"));
  }

  @Test
  void parsesV2CurrentPeakAndOomCountersWithoutConfusingGaugesWithPeaks() {
    final var sample = LocalMemoryEvidence.parseCgroup("120\n", "220\n", "300\n",
        "low 0\nhigh 1\nmax 0\noom 0\noom_kill 0\noom_group_kill 0\n");
    assertEquals(120, sample.currentBytes());
    assertEquals(220, sample.peakBytes());
    assertEquals(300, sample.limitBytes());
    assertEquals(0, sample.oomKillCount());
    assertEquals(1, sample.highEventCount());
    assertThrows(IllegalStateException.class,
        () -> LocalMemoryEvidence.parseCgroup("220", "120", "300", "oom_kill 0\n"));
    assertThrows(IllegalStateException.class,
        () -> LocalMemoryEvidence.parseCgroup("120", "220", "max", "oom_kill 0\n"));
    assertThrows(IllegalStateException.class,
        () -> LocalMemoryEvidence.parseCgroup("120", "220", "300", "high 0\n"));
    assertThrows(IllegalStateException.class,
        () -> LocalMemoryEvidence.parseCgroup("120", "220", "300", "oom_kill 1\n"));
  }

  @Test
  void rejectsCgroupPathsThatCannotBeAttributedToOneExactContainer() {
    assertEquals("/sys/fs/cgroup/kubepods/container", LocalMemoryEvidence.cgroupPath(
        "0::/kubepods/container\n"));
    assertThrows(IllegalStateException.class,
        () -> LocalMemoryEvidence.cgroupPath("0::/\n"));
    assertThrows(IllegalStateException.class,
        () -> LocalMemoryEvidence.cgroupPath("5:memory:/kubepods\n"));
    assertThrows(IllegalStateException.class,
        () -> LocalMemoryEvidence.cgroupPath("0::/kubepods/../foreign\n"));
  }

  @Test
  void hostMeminfoPreservesAvailableAndSwapSeparatelyFromPhysicalMemory() {
    final var host =
        LocalMemoryLinuxMetrics.hostMemory(
            """
            MemTotal:       16384 kB
            MemFree:         4096 kB
            MemAvailable:    8192 kB
            SwapTotal:      2048 kB
            """);
    assertEquals(16_777_216L, host.totalBytes());
    assertEquals(8_388_608L, host.availableBytes());
    assertEquals(2_097_152L, host.swapBytes());
    assertThrows(IllegalStateException.class,
        () -> LocalMemoryLinuxMetrics.hostMemory("MemTotal: 16384 kB\n"));
    assertThrows(IllegalStateException.class, () -> LocalMemoryLinuxMetrics.hostMemory(
        "MemTotal: 8192 kB\nMemAvailable: 16384 kB\nSwapTotal: 0 kB\n"));
  }
}
