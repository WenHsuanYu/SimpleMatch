package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Ensures missing or ambiguous cgroup observations cannot certify Local memory usage. */
class LocalMemoryEvidenceTest {
  @TempDir Path evidence;

  @Test
  void retainedSamplesIdentifyPhaseNodeAndContainerAndCannotBeOverwritten() throws Exception {
    final var json = new ObjectMapper();
    final var nodes = json.readTree(
        "{\"items\":[{\"metadata\":{\"name\":\"worker\",\"uid\":\"node-uid\"}}]}");
    final var live = new LocalMemoryBudget.Live(30,
        List.of(new LocalMemoryBudget.PodMemory("kafka-0", "pod-uid", "worker", "Running", 20, 30)),
        List.of(new LocalMemoryBudget.NodeMemory("worker", 100, 20)));
    final var measured = List.of(container("MEASURED", true));
    LocalMemoryEvidence.record(evidence, "after-business", nodes, live, measured);
    final var path = evidence.resolve("memory-after-business.json");
    assertTrue(Files.isRegularFile(path));
    final var receipt = json.readTree(path.toFile());
    assertEquals("after-business", receipt.path("phase").asText());
    assertEquals("node-uid", receipt.at("/nodeUids/worker").asText());
    assertEquals("pod-uid", receipt.at("/containers/0/podUid").asText());
    assertEquals("containerd://abc", receipt.at("/containers/0/containerId").asText());
    assertEquals(20, receipt.at("/containers/0/cgroup/peakBytes").asLong());
    assertEquals(10, receipt.at("/containers/0/process/rssBytes").asLong());
    assertThrows(java.nio.file.FileAlreadyExistsException.class,
        () -> LocalMemoryEvidence.record(evidence, "after-business", nodes, live, measured));
    assertEquals(receipt, json.readTree(path.toFile()));
    assertThrows(IllegalStateException.class, () -> LocalMemoryEvidence.record(evidence,
        "unverified", nodes, live, List.of(container("UNVERIFIED", false))));
    assertEquals("UNVERIFIED", json.readTree(evidence.resolve("memory-unverified.json").toFile())
        .at("/containers/0/status").asText());
  }

  @Test
  void completeKernelMemoryEvidenceDoesNotRequireJdkDiagnosticTools() {
    assertEquals("MEASURED", LocalMemoryEvidence.classify(List.of(container("MEASURED", true))));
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
