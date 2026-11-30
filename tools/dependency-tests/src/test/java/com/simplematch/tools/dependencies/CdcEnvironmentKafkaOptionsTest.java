package com.simplematch.tools.dependencies;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/** Verifies the JVM options passed to the CDC fixture's container launchers. */
final class CdcEnvironmentKafkaOptionsTest {
  private static final String SUMMARY = "-XX:NativeMemoryTracking=summary";
  private static final String OTHER_OPTIONS = "-Dfixture.first=one -Dfixture.second=two";

  @Test
  void suppliesSummaryTrackingToBrokerAndConnectLaunchers() throws Exception {
    try (var environment = new CdcEnvironment(1)) {
      for (var broker : environment.brokers) {
        assertTrue(broker.getEnvMap().getOrDefault("KAFKA_OPTS", "").endsWith(SUMMARY),
            "Kafka broker launch requires NMT summary");
      }
      for (var worker : environment.workers) {
        assertTrue(worker.getEnvMap().getOrDefault("KAFKA_OPTS", "").endsWith(SUMMARY),
            "Connect worker launch requires NMT summary");
      }
    }
  }

  @ParameterizedTest
  @MethodSource("inheritedOptions")
  void configuresEachContainerWithOneSummaryOption(String inherited, String expected)
      throws Exception {
    try (var environment = new CdcEnvironment(3, true, inherited)) {
      assertEquals(3, environment.brokers.size());
      assertEquals(2, environment.workers.size());
      for (var broker : environment.brokers) {
        assertEquals(expected, broker.getEnvMap().get("KAFKA_OPTS"), "Kafka broker launch");
      }
      for (var worker : environment.workers) {
        assertEquals(expected, worker.getEnvMap().get("KAFKA_OPTS"), "Connect worker launch");
      }
    }
  }

  private static Stream<Arguments> inheritedOptions() {
    final String instrumented = OTHER_OPTIONS + " " + SUMMARY;
    return Stream.of(
        Arguments.of(null, SUMMARY),
        Arguments.of(OTHER_OPTIONS, instrumented),
        Arguments.of(instrumented, instrumented),
        Arguments.of(OTHER_OPTIONS + " " + SUMMARY + " " + SUMMARY, instrumented),
        Arguments.of("-Dfixture.first=one -XX:NativeMemoryTracking=off -Dfixture.second=two",
            instrumented),
        Arguments.of("-XX:NativeMemoryTracking=detail " + OTHER_OPTIONS, instrumented));
  }
}
