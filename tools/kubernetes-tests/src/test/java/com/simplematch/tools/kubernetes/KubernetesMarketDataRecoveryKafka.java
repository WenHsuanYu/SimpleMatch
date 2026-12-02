package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.tools.kubernetes.KubernetesMarketDataPressureRecovery.Intent;
import com.simplematch.tools.kubernetes.KubernetesMarketDataPressureRecovery.Publication;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** Bounded, noncommitting read-committed publication audit for the run-owned Kafka broker. */
final class KubernetesMarketDataRecoveryKafka {
  static final String TOPIC = "marketdata.events";
  private static final int MAX_SCAN_BATCH = 64;
  private static final Duration OBSERVATION = Duration.ofMinutes(3);
  private static final Duration COMMAND = Duration.ofSeconds(30);
  private final KubernetesScenarioTarget target;
  private final Broker broker;
  private final MatchingTopologyProfile profile;

  KubernetesMarketDataRecoveryKafka(KubernetesScenarioTarget target, Broker broker,
      MatchingTopologyProfile profile) {
    this.target = target;
    this.broker = broker;
    this.profile = profile;
  }

  Map<Integer, Long> endOffsets(String time) throws Exception {
    final String output =
        target
            .client()
            .execute(
                "",
                COMMAND,
                "exec",
                broker.pod(),
                "-c",
                "kafka",
                "--",
                "/opt/kafka/bin/kafka-get-offsets.sh",
                "--bootstrap-server",
                "kafka:9092",
                "--topic",
                TOPIC,
                "--time",
                time)
            .checked();
    final var result = new TreeMap<Integer, Long>();
    for (String line : output.lines().toList()) {
      final var fields = line.split(":", -1);
      assertEquals(3, fields.length);
      assertEquals(TOPIC, fields[0]);
      final int partition = Integer.parseInt(fields[1]);
      final long offset = Long.parseLong(fields[2]);
      assertTrue(partition >= 0 && partition < profile.partitionCount() && offset >= 0);
      assertFalse(result.containsKey(partition));
      result.put(partition, offset);
    }
    assertEquals(profile.partitionCount(), result.size());
    return Map.copyOf(result);
  }

  Map<Integer, Long> zeroBoundary() {
    final var result = new TreeMap<Integer, Long>();
    for (int partition = 0; partition < profile.partitionCount(); partition++) {
      result.put(partition, 0L);
    }
    return Map.copyOf(result);
  }

  Map<Integer, Long> awaitCoverage(
      Map<String, Intent> expected,
      Map<Integer, Long> boundary,
      boolean freshGeneration,
      IntentReader reader,
      CheckedStep verifyFence)
      throws Exception {
    final var budget = OperationBudget.start(OBSERVATION);
    while (true) {
      budget.remaining();
      final var end = endOffsets("latest");
      final long count =
          end.entrySet().stream()
              .mapToLong(entry -> entry.getValue() - boundary.get(entry.getKey()))
              .sum();
      if (count >= expected.size()) {
        final var observed = scan(expected, end, budget);
        if (KubernetesMarketDataPublicationOracle.covered(
            expected, observed, boundary, profile)) {
          return end;
        }
      }
      if (freshGeneration) {
        verifyFence.run();
        assertEquals(expected, reader.read());
      }
      Thread.sleep(budget.remaining(Duration.ofMillis(500)));
    }
  }

  /** Freezes only committed rows visible at a complete, stable bounded output observation. */
  Coverage awaitStableCoverage(
      Map<String, Intent> minimum, boolean requireGrowth, IntentReader reader) throws Exception {
    final var budget = OperationBudget.start(OBSERVATION);
    Map<String, Intent> previous = minimum;
    while (true) {
      budget.remaining();
      final var end = endOffsets("latest");
      final var expected = reader.read();
      requireRetained(previous, expected);
      previous = expected;
      final long physical = end.values().stream().mapToLong(Long::longValue).sum();
      if (!expected.isEmpty()
          && (!requireGrowth || expected.size() > minimum.size())
          && physical >= expected.size()) {
        final var observed = scan(expected, end, budget);
        if (KubernetesMarketDataPublicationOracle.covered(
            expected, observed, zeroBoundary(), profile)
            && expected.equals(reader.read())) {
          return new Coverage(expected, end);
        }
      }
      Thread.sleep(budget.remaining(Duration.ofMillis(500)));
    }
  }

  List<Publication> scan(Map<String, Intent> expected, Map<Integer, Long> end) throws Exception {
    return scan(expected, end, OperationBudget.start(OBSERVATION));
  }

  private List<Publication> scan(
      Map<String, Intent> expected, Map<Integer, Long> end, OperationBudget budget)
      throws Exception {
    budget.remaining();
    assertEquals(
        zeroBoundary(), endOffsets("earliest"), "Fixture topic no longer has complete history");
    final var observed = new ArrayList<Publication>();
    final String pod = broker.pod();
    for (int partition = 0; partition < profile.partitionCount(); partition++) {
      for (long start = 0; start < end.get(partition); ) {
        final int count = (int) Math.min(MAX_SCAN_BATCH, end.get(partition) - start);
        // Base64 transport preserves arbitrary protobuf bytes through the text command adapter.
        final String encoded =
            target
                .client()
                .execute(
                    "",
                    budget.remaining(COMMAND),
                    "exec",
                    pod,
                    "-c",
                    "kafka",
                    "--",
                    "bash",
                    "-o",
                    "pipefail",
                    "-c",
                    "/opt/kafka/bin/kafka-console-consumer.sh \"$@\" | base64 -w0",
                    "consumer",
                    "--bootstrap-server",
                    "kafka:9092",
                    "--topic",
                    TOPIC,
                    "--partition",
                    Integer.toString(partition),
                    "--offset",
                    Long.toString(start),
                    "--max-messages",
                    Integer.toString(count),
                    "--timeout-ms",
                    "10000",
                    "--consumer-property",
                    "enable.auto.commit=false",
                    "--consumer-property",
                    "isolation.level=read_committed",
                    "--property",
                    "print.partition=true",
                    "--property",
                    "print.offset=true",
                    "--property",
                    "print.headers=true",
                    "--property",
                    "print.key=true")
                .checked();
        observed.addAll(
            KubernetesMarketDataPublicationOracle.parseFrames(
                Base64.getDecoder().decode(encoded.strip()), expected, partition, start, count,
                profile));
        start += count;
      }
    }
    budget.remaining();
    return List.copyOf(observed);
  }

  static void requireRetained(Map<String, Intent> before, Map<String, Intent> after) {
    before.forEach(
        (id, intent) -> assertEquals(intent, after.get(id), "Changed retained intent " + id));
  }

  @FunctionalInterface
  interface Broker {
    String pod() throws Exception;
  }

  @FunctionalInterface
  interface IntentReader {
    Map<String, Intent> read() throws Exception;
  }

  @FunctionalInterface
  interface CheckedStep {
    void run() throws Exception;
  }

  record Coverage(Map<String, Intent> intents, Map<Integer, Long> end) {}
}
