package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.List;
import org.junit.jupiter.api.Test;

class KubernetesMarketDataPressureRuntimeTest {
  private static final String ID = "a".repeat(64);
  private static final String NAMESPACE = "fixture";
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final KubernetesMarketDataPressureRuntime.Container OWNER =
      new KubernetesMarketDataPressureRuntime.Container(
          "node", "pod", "uid", "market-data-projection", "projection", ID);

  @Test
  void readsActualCpuAndRssAndRejectsMissingOrForeignStats() throws Exception {
    final var raw =
        JSON.readTree(
            """
            {"stats":[{"attributes":{"id":"CONTAINER_ID","metadata":{"name":"projection"},
            "labels":{"io.kubernetes.pod.uid":"uid","io.kubernetes.pod.namespace":"fixture",
            "io.kubernetes.pod.name":"pod"}},
            "cpu":{"timestamp":"1000","usageCoreNanoSeconds":{"value":"200"}},
            "memory":{"timestamp":"1001","rssBytes":{"value":"300"}}}]}
            """
                .replace("CONTAINER_ID", ID));
    final var measured =
        KubernetesMarketDataPressureRuntime.parse(raw, NAMESPACE, List.of(OWNER)).getFirst();
    assertEquals(200, measured.cpuNanos());
    assertEquals(300, measured.rssBytes());
    assertThrows(
        IllegalStateException.class,
        () -> KubernetesMarketDataPressureRuntime.parse(raw, "foreign", List.of(OWNER)));
    assertThrows(
        IllegalStateException.class,
        () ->
            KubernetesMarketDataPressureRuntime.parse(
                JSON.readTree("{\"stats\":[]}"), NAMESPACE, List.of(OWNER)));
    final var missing = raw.deepCopy();
    ((ObjectNode) missing.at("/stats/0/memory"))
        .remove("rssBytes");
    assertThrows(
        IllegalStateException.class,
        () -> KubernetesMarketDataPressureRuntime.parse(missing, NAMESPACE, List.of(OWNER)));
  }

  @Test
  void emptyRuntimeSamplesCannotCertifyAnInterval() {
    final var empty = new KubernetesMarketDataPressureRuntime.Sample("before", "after", List.of());
    assertThrows(
        IllegalStateException.class,
        () -> KubernetesMarketDataPressureRuntime.between(empty, empty));
  }

  @Test
  void comparesOnlyStableContainerIncarnationsAndRejectsCounterRegression() {
    final var before = sample(OWNER, 100, 200, 300);
    final var after = sample(OWNER, 200, 250, 350);
    final var interval = KubernetesMarketDataPressureRuntime.between(before, after);
    assertEquals(50, interval.continuing().getFirst().cpuDeltaNanos());
    assertEquals(0.5, interval.continuing().getFirst().averageCpuCores());
    assertEquals(350, interval.continuing().getFirst().rssAfterBytes());
    assertThrows(
        IllegalStateException.class,
        () -> KubernetesMarketDataPressureRuntime.between(before, sample(OWNER, 200, 199, 300)));
    final var replacement =
        new KubernetesMarketDataPressureRuntime.Container(
            "node", "new-pod", "new-uid", "market-data-projection", "projection", "b".repeat(64));
    final var changed =
        KubernetesMarketDataPressureRuntime.between(before, sample(replacement, 200, 10, 250));
    assertEquals(List.of(), changed.continuing());
    assertEquals(List.of(OWNER), changed.removed());
    assertEquals(List.of(replacement), changed.added());
  }

  private static KubernetesMarketDataPressureRuntime.Sample sample(
      KubernetesMarketDataPressureRuntime.Container owner, long time, long cpu, long rss) {
    return new KubernetesMarketDataPressureRuntime.Sample(
        "before",
        "after",
        List.of(new KubernetesMarketDataPressureRuntime.Measurement(owner, time, cpu, time, rss)));
  }

  @Test
  void phaseIntervalsPermitOnlyExplicitProjectionTransitions() {
    final var shared =
        new KubernetesMarketDataPressureRuntime.Container(
            "node", "postgres", "pg-uid", "postgres", "postgres", "c".repeat(64));
    final var resumed =
        new KubernetesMarketDataPressureRuntime.Container(
            "node", "new-pod", "new-uid", "market-data-projection", "projection", "d".repeat(64));
    final var healthy =
        new KubernetesMarketDataPressureRuntime.Sample(
            "before",
            "after",
            List.of(
                new KubernetesMarketDataPressureRuntime.Measurement(shared, 100, 200, 100, 300),
                new KubernetesMarketDataPressureRuntime.Measurement(OWNER, 100, 200, 100, 300)));
    final var fenced = sample(shared, 200, 250, 350);
    final var recovered =
        new KubernetesMarketDataPressureRuntime.Sample(
            "before",
            "after",
            List.of(
                new KubernetesMarketDataPressureRuntime.Measurement(shared, 300, 300, 300, 400),
                new KubernetesMarketDataPressureRuntime.Measurement(resumed, 300, 10, 300, 300)));
    assertEquals(
        List.of(OWNER),
        KubernetesMarketDataPressureRuntime.phaseInterval(healthy, fenced, false, true).removed());
    assertEquals(
        List.of(resumed),
        KubernetesMarketDataPressureRuntime.phaseInterval(fenced, recovered, true, false).added());
    assertThrows(
        IllegalStateException.class,
        () -> KubernetesMarketDataPressureRuntime.phaseInterval(healthy, fenced, false, false));
    assertThrows(
        IllegalStateException.class,
        () -> KubernetesMarketDataPressureRuntime.phaseInterval(healthy, recovered, false, false));
    assertThrows(
        IllegalStateException.class,
        () ->
            KubernetesMarketDataPressureRuntime.phaseInterval(
                healthy, sample(OWNER, 200, 250, 350), false, true));
  }
}
