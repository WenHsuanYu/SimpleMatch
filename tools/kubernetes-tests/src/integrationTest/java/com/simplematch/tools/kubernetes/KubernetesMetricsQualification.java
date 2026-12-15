package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeoutException;

/** Observes the deployed Grafana datasource; never supplies business authority. */
final class KubernetesMetricsQualification {
  private static final Duration BUDGET = Duration.ofMinutes(2);
  private static final String PROMETHEUS = "/api/datasources/proxy/uid/prometheus/api/v1/query";
  private static final String JOB_PATTERN =
      "gateway|risk-cdc|account-service|persistence|query-service|unified-market-data";
  private static final Set<String> JAVA_JOBS = Set.of("gateway", "risk-cdc", "account-service",
      "persistence", "query-service", "unified-market-data");
  private static final Set<String> JOBS = Set.of("gateway", "risk-cdc", "account-service",
      "persistence", "query-service", "unified-market-data", "matching-owners");
  private static final Set<String> OWNERS = Set.of("0", "1", "2", "3", "4");
  private static final Set<String> OPERATIONS = Set.of("open", "pause_new_orders");
  private static final String PAUSE =
      "simplematch_gateway_transitions_total{job=\"gateway\",operation=\"pause_new_orders\","
          + "from=\"open\",to=\"new_orders_paused\"}";
  private static final String REOPEN =
      "simplematch_gateway_transitions_total{job=\"gateway\",operation=\"open\","
          + "from=\"new_orders_paused\",to=\"open\"}";
  private static final System.Logger LOG =
      System.getLogger(KubernetesMetricsQualification.class.getName());

  private KubernetesMetricsQualification() {}

  static Optional<Map<String, Double>> countersBefore(KubernetesScenarioTarget target,
      Path evidence, List<Throwable> failures) throws Exception {
    final var budget = OperationBudget.start(BUDGET);
    final String selector = countersAfter(Instant.now());
    try (var forward = target.client().forward("service/simplematch-grafana", 3000,
        evidence.resolve("metrics-before-forward.log"), 0,
        budget.remaining(Duration.ofSeconds(30)));
        var http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build()) {
      final var client = new Queries(new KubernetesDiagnosticHttp(http, forward.port(), budget));
      final var counters = client.await(selector, "operation", OPERATIONS);
      assertTrue(counters.values().stream().allMatch(value -> value >= 0
          && value < 0x1.0p53 && Math.rint(value) == value));
      LOG.log(System.Logger.Level.INFO, "Gateway transition counters before fault: " + counters);
      return Optional.of(counters);
    } catch (IOException | TimeoutException | AssertionError failure) {
      if (Thread.currentThread().isInterrupted()) {
        throw failure;
      }
      failures.add(failure);
      return Optional.empty();
    }
  }

  static void verify(KubernetesScenarioTarget target, Path evidence,
      Optional<Map<String, Double>> before, List<Throwable> failures) throws Exception {
    final var budget = OperationBudget.start(BUDGET);
    final String selector = countersAfter(Instant.now());
    try (var forward = target.client().forward("service/simplematch-grafana", 3000,
        evidence.resolve("metrics-after-forward.log"), 0, budget.remaining(Duration.ofSeconds(30)));
        var http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build()) {
      final var client = new Queries(new KubernetesDiagnosticHttp(http, forward.port(), budget));
      final var dashboard =
          client.http().get("/api/dashboards/uid/simplematch-local-gateway-matching-risk");
      assertEquals("simplematch-local-gateway-matching-risk",
          dashboard.at("/dashboard/uid").asText());
      final var up = client.await(
          fresh("up{job=~\"" + JOB_PATTERN + "|matching-owners\"}") + " == 1",
          "job", JOBS);
      final var java = client.await(
          fresh("process_uptime_seconds{job=~\"" + JOB_PATTERN + "\"}")
          + " >= 1", "job", JAVA_JOBS);
      final var owners = client.await(ownerHealth(), "partition", OWNERS);
      final var progress = client.await(fresh(owner("highest_contiguous_completed_offset"))
          + " >= -1", "partition", OWNERS);
      final String age = "(time() - " + cdcMetric("observation_updated_at_unix_ms") + " / 1000)";
      final var cdc = client.await(age + " >= 0 and " + age + " < 30"
          + " and on(job) (" + cdcMetric("connector_lag_events") + " >= 0)"
          + " and on(job) (" + cdcMetric("outbox_age_millis") + " >= 0)",
          "job", Set.of("risk-cdc"));
      client.await(fresh("simplematch_gateway_admission_state{job=\"gateway\",state=\"open\"}")
          + " == 1", "job", Set.of("gateway"));
      final var after = client.await(selector, "operation", OPERATIONS);
      if (before.isPresent()) {
        for (String operation : OPERATIONS) {
          assertEquals(before.orElseThrow().get(operation) + 1, after.get(operation),
              "Expected the independently audited transition: " + operation);
        }
      }
      LOG.log(System.Logger.Level.INFO, "Deployed metrics: UP=" + up.keySet()
          + ", Java uptime=" + java.keySet() + ", fresh ready Native partitions=" + owners.keySet()
          + ", local completion=" + progress + ", Risk CDC age=" + cdc
          + ", Gateway transitions=" + after + ", Grafana dashboard present");
    } catch (IOException | TimeoutException | AssertionError failure) {
      if (Thread.currentThread().isInterrupted()) {
        throw failure;
      }
      failures.add(failure);
    }
  }

  private static String countersAfter(Instant boundary) {
    // Apply timestamp() to raw selectors, not to a derived instant vector.
    final double seconds = boundary.toEpochMilli() / 1000.0;
    return "(" + fresh(PAUSE) + " and (timestamp(" + PAUSE + ") >= " + seconds
        + ")) or (" + fresh(REOPEN) + " and (timestamp(" + REOPEN + ") >= " + seconds + "))";
  }

  private static String owner(String name) {
    return "simplematch_matching_" + name + "{job=\"matching-owners\"}";
  }

  private static String cdcMetric(String metric) {
    return fresh("simplematch_delivery_observations{job=\"risk-cdc\","
        + "component=\"risk-cdc-delivery\",metric=\"" + metric + "\"}");
  }

  private static String ownerHealth() {
    // The Collector can scrape successfully while one source is stale or absent.
    final String age = "(time() - (" + fresh(owner("updated_at_epoch_ms")) + ") / 1000)";
    String query = age + " >= 0 and " + age + " < 15";
    for (String flag : List.of("runtime_ready", "partition_open", "ownership_permitted")) {
      query += " and on(partition) (" + fresh(owner(flag)) + " == 1)";
    }
    query += " and on(partition) (" + fresh(owner("pending_inputs")) + " >= 0)";
    for (String queue : List.of("input_ring", "output_ring", "pending_publications")) {
      final String count = queue.equals("pending_publications") ? queue : queue + "_occupancy";
      final String capacity = fresh(owner(queue + "_capacity"));
      query += " and on(partition) (" + capacity + " > 0)"
          + " and on(partition) (" + fresh(owner(count)) + " >= 0)"
          + " and on(partition) (" + fresh(owner(count)) + " <= on(partition) " + capacity + ")";
    }
    return query;
  }

  private static String fresh(String selector) {
    final String age = "time() - timestamp(" + selector + ")";
    return "(" + selector + " and (" + age + " >= 0) and (" + age + " < 15))";
  }

  private record Queries(KubernetesDiagnosticHttp http) {
    Map<String, Double> await(String expression, String label, Set<String> expected)
        throws Exception {
      while (true) {
        final var response = http.get(PROMETHEUS + "?query="
            + URLEncoder.encode(expression, StandardCharsets.UTF_8));
        assertEquals("success", response.path("status").asText(), "Prometheus query failed");
        assertEquals("vector", response.at("/data/resultType").asText());
        final var rows = response.at("/data/result");
        assertTrue(rows.isArray(), "Expected a Prometheus instant vector");
        final var samples = new HashMap<String, Double>();
        for (var row : rows) {
          final String key = row.path("metric").path(label).asText();
          assertTrue(row.path("value").isArray() && row.path("value").size() == 2
              && row.at("/value/0").isNumber() && row.at("/value/1").isTextual(),
              "Malformed diagnostic sample: " + key);
          final double value;
          try {
            value = Double.parseDouble(row.at("/value/1").asText());
          } catch (NumberFormatException malformed) {
            throw new IOException("Invalid diagnostic sample: " + key, malformed);
          }
          assertTrue(Double.isFinite(value), "Nonfinite diagnostic sample: " + key);
          assertTrue(samples.putIfAbsent(key, value) == null, "Duplicate series: " + key);
        }
        if (samples.keySet().equals(expected)) {
          return Map.copyOf(samples);
        }
        try {
          Thread.sleep(http.budget().remaining(Duration.ofSeconds(1)));
        } catch (TimeoutException expired) {
          throw new AssertionError("Missing diagnostic samples for " + expression
              + "; observed " + samples.keySet() + ", expected " + expected, expired);
        }
      }
    }
  }
}
