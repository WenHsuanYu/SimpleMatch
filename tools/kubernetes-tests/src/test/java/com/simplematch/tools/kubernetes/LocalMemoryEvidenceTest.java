package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import org.junit.jupiter.api.Test;

/** Ensures missing or ambiguous cgroup observations cannot certify Local memory usage. */
class LocalMemoryEvidenceTest {
  private static final String MISSING_JCMD = "java.io.IOException: command failed with exit 1: "
      + "time=\"2026-11-28T19:32:35Z\" level=fatal msg=\"OCI runtime exec failed: "
      + "exec: \\\"jcmd\\\": executable file not found in $PATH\"\n";
  private static final String NMT_DISABLED = "1:\nNative memory tracking is not enabled\n";

  @Test
  void focusedRunCanContinueWithExplicitIncompleteJvmToolingOnlyAfterCoreMeasurements() {
    final var kafka = container("UNVERIFIED", MISSING_JCMD, true);
    assertEquals("PARTIAL_JVM_UNVERIFIED", LocalMemoryEvidence.classify(
        List.of(kafka), LocalMemoryEvidence.JvmPolicy.FOCUSED_JVM_TOOL_LIMITATION));
    assertThrows(IllegalStateException.class, () -> LocalMemoryEvidence.classify(
        List.of(kafka), LocalMemoryEvidence.JvmPolicy.STRICT));
    assertEquals("MEASURED", LocalMemoryEvidence.classify(
        List.of(container("MEASURED", "", true)),
        LocalMemoryEvidence.JvmPolicy.FOCUSED_JVM_TOOL_LIMITATION));
  }

  @Test
  void focusedRunStillRejectsMissingCgroupOrNonToolJvmFailures() {
    assertThrows(IllegalStateException.class, () -> LocalMemoryEvidence.classify(
        List.of(container("UNVERIFIED", MISSING_JCMD, false)),
        LocalMemoryEvidence.JvmPolicy.FOCUSED_JVM_TOOL_LIMITATION));
    assertThrows(IllegalStateException.class, () -> LocalMemoryEvidence.classify(
        List.of(container("UNVERIFIED", "jcmd attach permission denied", true)),
        LocalMemoryEvidence.JvmPolicy.FOCUSED_JVM_TOOL_LIMITATION));
    assertThrows(IllegalStateException.class, () -> LocalMemoryEvidence.classify(
        List.of(container("UNVERIFIED", MISSING_JCMD + "another failure", true)),
        LocalMemoryEvidence.JvmPolicy.FOCUSED_JVM_TOOL_LIMITATION));
    assertThrows(IllegalStateException.class, () -> LocalMemoryEvidence.classify(
        List.of(new LocalMemoryEvidence.ContainerMemory("kafka-0", "pod-uid", "worker", "kafka",
            "containerd://abc", "MEASURED", "",
            new LocalMemoryEvidence.CgroupMemory(10, 20, 30, 0, 0),
            new LocalMemoryEvidence.ProcessMemory(10, 20), "UNVERIFIED", "", "")),
        LocalMemoryEvidence.JvmPolicy.FOCUSED_JVM_TOOL_LIMITATION));
  }

  @Test
  void focusedRunRecordsAbsentKafkaConnectNmtAsPartialOnlyWithMeasuredHeapAndCore() {
    final var connect = kafkaConnect("1:\n garbage-first heap total 524288K\n",
        NMT_DISABLED, true);
    assertEquals("PARTIAL_JVM_UNVERIFIED", LocalMemoryEvidence.classify(List.of(connect),
        LocalMemoryEvidence.JvmPolicy.FOCUSED_JVM_DIAGNOSTIC_LIMITATION));
    assertThrows(IllegalStateException.class, () -> LocalMemoryEvidence.classify(
        List.of(connect), LocalMemoryEvidence.JvmPolicy.STRICT));
    assertThrows(IllegalStateException.class, () -> LocalMemoryEvidence.classify(
        List.of(connect), LocalMemoryEvidence.JvmPolicy.FOCUSED_JVM_TOOL_LIMITATION));
    assertEquals("PARTIAL_JVM_UNVERIFIED", LocalMemoryEvidence.classify(
        List.of(connect, container("UNVERIFIED", MISSING_JCMD, true)),
        LocalMemoryEvidence.JvmPolicy.FOCUSED_JVM_DIAGNOSTIC_LIMITATION));
  }

  @Test
  void focusedRunRejectsMissingOrAmbiguousNmtIndicators() {
    for (var connect : List.of(
        kafkaConnect("", NMT_DISABLED, true),
        kafkaConnect("1:\n garbage-first heap total 524288K\n", "", true),
        kafkaConnect("1:\n garbage-first heap total 524288K\n",
            NMT_DISABLED + "unexpected failure\n", true),
        kafkaConnect("1:\n garbage-first heap total 524288K\n", NMT_DISABLED, false))) {
      assertThrows(IllegalStateException.class, () -> LocalMemoryEvidence.classify(
          List.of(connect), LocalMemoryEvidence.JvmPolicy.FOCUSED_JVM_DIAGNOSTIC_LIMITATION));
    }
    final var anotherJvm = new LocalMemoryEvidence.ContainerMemory("risk-service", "uid", "node",
        "risk-service", "containerd://abc", "UNVERIFIED",
        "JVM heap/native indicators unavailable",
        new LocalMemoryEvidence.CgroupMemory(10, 20, 30, 0, 0),
        new LocalMemoryEvidence.ProcessMemory(10, 20), "UNVERIFIED",
        "1:\n garbage-first heap total 524288K\n", NMT_DISABLED);
    assertThrows(IllegalStateException.class, () -> LocalMemoryEvidence.classify(
        List.of(anotherJvm), LocalMemoryEvidence.JvmPolicy.FOCUSED_JVM_DIAGNOSTIC_LIMITATION));
  }

  private static LocalMemoryEvidence.ContainerMemory kafkaConnect(
      String heap, String nativeInfo, boolean measuredCore) {
    return new LocalMemoryEvidence.ContainerMemory(
        "kafka-connect-0", "pod-uid", "worker", "kafka-connect", "containerd://abc",
        "UNVERIFIED", "JVM heap/native indicators unavailable",
        measuredCore ? new LocalMemoryEvidence.CgroupMemory(10, 20, 30, 0, 0) : null,
        measuredCore ? new LocalMemoryEvidence.ProcessMemory(10, 20) : null,
        "UNVERIFIED", heap, nativeInfo);
  }

  private static LocalMemoryEvidence.ContainerMemory container(
      String status, String limitation, boolean measuredCore) {
    return new LocalMemoryEvidence.ContainerMemory(
        "kafka-0", "pod-uid", "worker", "kafka", "containerd://abc", status,
        limitation,
        measuredCore ? new LocalMemoryEvidence.CgroupMemory(10, 20, 30, 0, 0) : null,
        measuredCore ? new LocalMemoryEvidence.ProcessMemory(10, 20) : null,
        "MEASURED".equals(status) ? "MEASURED" : "UNVERIFIED", "", "");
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
    final var host = LocalMemoryLinuxMetrics.hostMemory(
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
