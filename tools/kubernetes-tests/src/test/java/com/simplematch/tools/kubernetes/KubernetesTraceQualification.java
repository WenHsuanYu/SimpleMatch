package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeoutException;

/** Qualifies representative traces from the existing deployed workload, not business outcomes. */
final class KubernetesTraceQualification {
  private static final String TEMPO = "/api/datasources/proxy/uid/tempo/api";
  private static final String ADMISSION =
      "simplematch.risk.v2.OrderAdmissionService/SubmitNewOrder";
  private static final String RESERVE = "simplematch.account.v2.AccountReservationService/Reserve";
  private static final List<Rpc> CHAIN = List.of(
      new Rpc("quickfix-gateway", ADMISSION, "client", "3"),
      new Rpc("risk-service", ADMISSION, "server", "2"),
      new Rpc("risk-service", RESERVE, "client", "3"),
      new Rpc("account-service", RESERVE, "server", "2"));
  private static final System.Logger LOG =
      System.getLogger(KubernetesTraceQualification.class.getName());

  private KubernetesTraceQualification() {}

  static void verify(KubernetesScenarioTarget target, Path evidence, Instant started,
      List<Throwable> failures) throws Exception {
    final var budget = OperationBudget.start(Duration.ofMinutes(2));
    try (var forward = target.client().forward("service/simplematch-grafana", 3000,
        evidence.resolve("traces-forward.log"), 0, budget.remaining(Duration.ofSeconds(30)));
        var http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build()) {
      final var client = new KubernetesDiagnosticHttp(http, forward.port(), budget);
      awaitAdmission(client, started);
      awaitTrace(client, started, "Persistence",
          "{resource.service.name = \"persistence\" && name = \"matching.events process\""
              + " && kind = consumer}");
      awaitTrace(client, started, "Query",
          "{resource.service.name = \"query-service\" && kind = server"
              + " && name = \"http get /api/v1/orders/{orderId}/executions\"}");
      awaitTrace(client, started, "Unified Market Data",
          "{resource.service.name = \"unified-market-data\" && kind = server"
              + " && name = \"simplematch.marketdata.runtime.v1.MarketDataService/"
              + "SubscribeMarketDataSnapshots\"}");
      awaitTrace(client, started, "Matching recovery",
          "{resource.service.name = \"matching-engine\""
              + " && name = \"matching.partition.recovery\" && status = ok}");
    } catch (IOException | TimeoutException | AssertionError failure) {
      if (Thread.currentThread().isInterrupted()) {
        throw failure;
      }
      failures.add(new AssertionError("#323 trace qualification failed", failure));
    }
  }

  private static void awaitAdmission(KubernetesDiagnosticHttp client, Instant started)
      throws Exception {
    // A missing external parent can cause structural search to omit real chains.
    final String expression = String.join(" && ", CHAIN.stream().map(Rpc::search).toList());
    while (true) {
      for (var candidate : search(client, expression, started, 50)) {
        final String trace = candidate.path("traceID").asText();
        if (trace.matches("[0-9a-f]{32}") && !trace.equals("0".repeat(32))) {
          final var response = client.find(TEMPO + "/traces/" + trace);
          if (response.isPresent() && admissionChain(response.orElseThrow(), trace)) {
            LOG.log(System.Logger.Level.INFO,
                "Gateway/Risk/Account trace " + trace + ": four RPC spans, three parent edges");
            return;
          }
        }
      }
      Thread.sleep(client.budget().remaining(Duration.ofSeconds(1)));
    }
  }

  private static void awaitTrace(KubernetesDiagnosticHttp client, Instant started, String name,
      String expression) throws Exception {
    while (true) {
      for (var candidate : search(client, expression, started, 1)) {
        final String trace = candidate.path("traceID").asText();
        if (trace.matches("[0-9a-f]{32}") && !trace.equals("0".repeat(32))) {
          LOG.log(System.Logger.Level.INFO, name + " trace " + trace);
          return;
        }
      }
      Thread.sleep(client.budget().remaining(Duration.ofSeconds(1)));
    }
  }

  private static JsonNode search(KubernetesDiagnosticHttp client, String expression,
      Instant started, int limit) throws Exception {
    final var response = client.get(TEMPO + "/search?q="
        + URLEncoder.encode(expression, StandardCharsets.UTF_8) + "&limit=" + limit
        + "&start=" + started.getEpochSecond() + "&end=" + Instant.now().getEpochSecond());
    final var traces = response.path("traces");
    if (traces.isMissingNode() || traces.isNull()) {
      return traces;
    }
    assertTrue(traces.isArray(), "Tempo search must return trace candidates");
    return traces;
  }

  private static boolean admissionChain(JsonNode trace, String traceId) {
    final Map<String, AdmissionSpan> spans = new HashMap<>();
    for (var batch : trace.path("batches")) {
      String service = "";
      for (var attribute : batch.at("/resource/attributes")) {
        if ("service.name".equals(attribute.path("key").asText())) {
          service = attribute.at("/value/stringValue").asText();
        }
      }
      for (var scope : batch.path("scopeSpans")) {
        for (var span : scope.path("spans")) {
          final var rpc = matchingRpc(service, span);
          if (rpc != null) {
            final String id = hexId(span.path("spanId").asText(), 8);
            if (!traceId.equals(hexId(span.path("traceId").asText(), 16))
                || id.isEmpty() || !validTiming(span)
                || spans.putIfAbsent(id,
                    new AdmissionSpan(rpc, hexId(span.path("parentSpanId").asText(), 8))) != null) {
              return false;
            }
          }
        }
      }
    }
    for (var account : spans.entrySet()) {
      if (account.getValue().rpc().equals(CHAIN.getLast())
          && followsChain(account.getKey(), spans)) {
        return true;
      }
    }
    return false;
  }

  private static boolean followsChain(String id, Map<String, AdmissionSpan> spans) {
    final var seen = new HashSet<String>();
    String current = id;
    for (int index = CHAIN.size() - 1; index >= 0; index--) {
      final var span = spans.get(current);
      if (span == null || !span.rpc().equals(CHAIN.get(index)) || !seen.add(current)) {
        return false;
      }
      current = span.parent();
    }
    return !seen.contains(current);
  }

  private static Rpc matchingRpc(String service, JsonNode span) {
    for (var rpc : CHAIN) {
      if (rpc.matches(service, span)) {
        return rpc;
      }
    }
    return null;
  }

  private static boolean validTiming(JsonNode span) {
    final long start = span.path("startTimeUnixNano").asLong(-1);
    final long end = span.path("endTimeUnixNano").asLong(-1);
    return start > 0 && end >= start;
  }

  private static String hexId(String value, int bytes) {
    if (value.matches("[0-9a-f]{" + bytes * 2 + "}") && !value.equals("0".repeat(bytes * 2))) {
      return value;
    }
    try {
      final byte[] decoded = Base64.getDecoder().decode(value);
      final String hex = HexFormat.of().formatHex(decoded);
      return decoded.length == bytes && !hex.equals("0".repeat(bytes * 2)) ? hex : "";
    } catch (IllegalArgumentException invalid) {
      return "";
    }
  }

  private record Rpc(String service, String name, String kind, String number) {
    String search() {
      return "{resource.service.name = \"" + service + "\" && name = \"" + name
          + "\" && kind = " + kind + "}";
    }

    boolean matches(String actualService, JsonNode span) {
      final String actualKind = span.path("kind").asText();
      return service.equals(actualService) && name.equals(span.path("name").asText())
          && (actualKind.equals("SPAN_KIND_" + kind.toUpperCase(Locale.ROOT))
              || actualKind.equals(number));
    }
  }

  private record AdmissionSpan(Rpc rpc, String parent) {}
}
