package com.simplematch.tools.kubernetes;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/** Parses container-specific cgroup-v2 memory counters and Linux process RSS. */
final class LocalMemoryLinuxMetrics {
  private LocalMemoryLinuxMetrics() {}

  /** Snapshot of the host's physical RAM and swap, in separate byte quantities. */
  record HostMemory(long totalBytes, long availableBytes, long swapBytes) {}

  static HostMemory hostMemory(String meminfo) {
    final var required = Set.of("MemTotal:", "MemAvailable:", "SwapTotal:");
    final var values = new HashMap<String, Long>();
    final var splitter = Pattern.compile("\\s+");
    for (var line : meminfo.lines().toList()) {
      final var words = splitter.splitAsStream(line.strip()).toList();
      if (!words.isEmpty() && required.contains(words.getFirst())) {
        if (words.size() != 3 || !"kB".equals(words.get(2))
            || values.containsKey(words.getFirst())) {
          throw new IllegalStateException("Invalid host memory counter");
        }
        values.put(words.getFirst(), Math.multiplyExact(unsigned(words.get(1)), 1024));
      }
    }
    return requireHostSnapshot(values);
  }

  private static HostMemory requireHostSnapshot(Map<String, Long> values) {
    final Long total = values.get("MemTotal:");
    final Long available = values.get("MemAvailable:");
    final Long swap = values.get("SwapTotal:");
    if (total == null || available == null || swap == null || total <= 0 || available > total) {
      throw new IllegalStateException("Missing or inconsistent host memory snapshot");
    }
    return new HostMemory(total, available, swap);
  }

  static String cgroupPath(String observed) {
    final var lines = observed.lines().toList();
    if (lines.size() != 1 || !lines.getFirst().startsWith("0::/")) {
      throw new IllegalStateException("Container has no unambiguous cgroup-v2 path");
    }
    final String relative = lines.getFirst().substring(3);
    if ("/".equals(relative) || relative.contains("..")
        || !relative.matches("/[A-Za-z0-9_./:-]+")) {
      throw new IllegalStateException("Unsafe or non-container cgroup path");
    }
    return "/sys/fs/cgroup" + relative;
  }

  static LocalMemoryEvidence.CgroupMemory parseCgroup(String current, String peak,
      String limit, String events) {
    final long currentBytes = unsigned(current.strip());
    final long peakBytes = unsigned(peak.strip());
    final long limitBytes = unsigned(limit.strip());
    if (currentBytes > peakBytes || peakBytes > limitBytes) {
      throw new IllegalStateException("Inconsistent cgroup current/peak/limit counters");
    }
    final var counters = parseEvents(events);
    final Long killed = counters.get("oom_kill");
    if (killed == null) {
      throw new IllegalStateException("Cgroup OOM kill counter is missing");
    }
    if (killed != 0 || counters.getOrDefault("oom", 0L) != 0) {
      throw new LocalMemoryBudget.ActualFailure("Cgroup observed an OOM or OOM kill");
    }
    return new LocalMemoryEvidence.CgroupMemory(currentBytes, peakBytes, limitBytes,
        counters.getOrDefault("high", 0L), killed);
  }

  private static Map<String, Long> parseEvents(String events) {
    final var counters = new HashMap<String, Long>();
    for (var line : events.lines().toList()) {
      final var fields = Pattern.compile(" +").splitAsStream(line.trim()).toList();
      if (fields.size() != 2
          || counters.putIfAbsent(fields.get(0), unsigned(fields.get(1))) != null) {
        throw new IllegalStateException("Malformed cgroup memory.events entry");
      }
    }
    return counters;
  }

  static LocalMemoryEvidence.ProcessMemory processMemory(String status) {
    final var values = new HashMap<String, Long>();
    for (var line : status.lines().toList()) {
      if (line.startsWith("VmRSS:") || line.startsWith("VmHWM:")) {
        final var entry = rssEntry(line);
        values.put(entry.name(), entry.bytes());
      }
    }
    if (!values.containsKey("VmRSS:") || !values.containsKey("VmHWM:")) {
      throw new IllegalStateException("Missing process RSS or historical high-water");
    }
    return new LocalMemoryEvidence.ProcessMemory(values.get("VmRSS:"), values.get("VmHWM:"));
  }

  private static RssEntry rssEntry(String line) {
    final var fields = Pattern.compile("\\s+").splitAsStream(line.strip())
        .toList();
    if (fields.size() != 3 || !"kB".equals(fields.get(2))) {
      throw new IllegalStateException("Malformed process RSS/HWM information");
    }
    return new RssEntry(fields.get(0), Math.multiplyExact(unsigned(fields.get(1)), 1024));
  }

  private static long unsigned(String value) {
    if (value.isEmpty()) {
      throw new IllegalStateException("Missing unsigned memory counter");
    }
    if (!value.matches("[0-9]+")) {
      throw new IllegalStateException("Invalid unsigned memory counter");
    }
    try {
      return Long.parseLong(value);
    } catch (NumberFormatException invalid) {
      throw new IllegalStateException("Memory counter exceeds signed long range", invalid);
    }
  }

  private record RssEntry(String name, long bytes) {}
}
