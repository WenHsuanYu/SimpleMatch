package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.simplematch.marketreference.MatchingTopologyProfile;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpHeaders;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/** Reads the exact Kafka source through one verified run-owned observer Pod. */
final class KubernetesMatchingObserverTransport {
  private final KubernetesScenarioTarget target;
  private final KubernetesObserverPodLifecycle lifecycle;
  private final MatchingTopologyProfile profile;
  private final ObjectMapper json = new ObjectMapper();

  KubernetesMatchingObserverTransport(KubernetesScenarioTarget target,
      KubernetesObserverPodLifecycle lifecycle, MatchingTopologyProfile profile) {
    this.target = target;
    this.lifecycle = lifecycle;
    this.profile = java.util.Objects.requireNonNull(profile, "profile");
  }

  @FunctionalInterface
  interface PodAvailability {
    void requireAvailable(Duration minimumRemaining) throws Exception;
  }

  /** Checks the original Pod within one monotonic budget shared with the following operation. */
  static void requireAvailableWithinBudget(OperationBudget budget, Duration lifetimeSlack,
      PodAvailability availability) throws Exception {
    availability.requireAvailable(budget.remaining().plus(lifetimeSlack));
    budget.remaining();
  }

  JsonNode request(String operation, String body, Duration duration) throws Exception {
    final var budget = OperationBudget.start(duration);
    requireAvailableWithinBudget(budget, Duration.ofSeconds(5), lifecycle::requireAvailable);
    final var log = target.run().evidence().resolve(forwardLogName(operation));
    final HttpResponse<String> response;
    try (var forward = target.client().forward("pod/" + lifecycle.name(), 8081, log, 0,
            budget.remaining(Duration.ofSeconds(30)));
        var http = HttpClient.newBuilder()
            .connectTimeout(budget.remaining(Duration.ofSeconds(3))).build()) {
      final var request = HttpRequest.newBuilder(URI.create(
          "http://127.0.0.1:" + forward.port() + "/" + operation))
          .timeout(budget.remaining(
              Duration.ofSeconds("close-barriers".equals(operation)
                  || "matching-events-page".equals(operation)
                  || "initial-open-barriers".equals(operation) ? 30 : 5)))
          .header("Content-Type", "application/json")
          .POST(HttpRequest.BodyPublishers.ofString(body)).build();
      response = http.send(request, HttpResponse.BodyHandlers.ofString());
    }
    // Retryable classification is permitted only after transport cleanup succeeded.
    budget.remaining();
    requireSuccess(operation, response.statusCode(), response.headers());
    final var snapshot = json.readTree(response.body());
    budget.remaining();
    Files.delete(log); // Retain failed transport logs for diagnosis.
    return snapshot;
  }

  static String forwardLogName(String operation) {
    final String unique = "matching-events-page".equals(operation)
        || "matching-committed-positions".equals(operation)
        ? "-" + java.util.UUID.randomUUID() : "";
    return "kafka-" + operation + unique + "-forward.log";
  }

  static void requireSuccess(String operation, int status, HttpHeaders headers)
      throws IOException {
    if (status == 200) {
      return;
    }
    if ("matching-committed-positions".equals(operation) && status == 503
        && headers.allValues("Retry-After").equals(List.of("0"))) {
      throw new StablePositionsUnavailable();
    }
    throw new IOException("Kafka " + operation + " observer returned HTTP " + status);
  }

  static final class StablePositionsUnavailable extends IOException {
    StablePositionsUnavailable() {
      super("Kafka stable committed positions are unavailable");
    }
  }

  JsonNode invoke(String main, JsonNode command, long offset,
      JsonNode commandsBefore) throws Exception {
    final var budget = OperationBudget.start(Duration.ofSeconds(85));
    requireAvailableWithinBudget(budget, Duration.ofSeconds(10), lifecycle::requireAvailable);
    final var arguments = new ArrayList<>(List.of(
        "exec", lifecycle.name(), "-c", "observer", "--", "java",
        "-cp", "/app/lib/*", "com.simplematch.tools.riskmatchinge2e." + main,
        "--bootstrap", "kafka:9092", "--topic", "matching.events",
        "--partition", command.required("routingPartition").asText(),
        "--start-offset", Long.toString(offset),
        "--command-id", command.required("commandId").asText(),
        "--order-id", command.required("orderId").asText(),
        "--timeout-seconds", "60",
        "--topology-profile", profile.name()));
    if (commandsBefore != null) {
      if (!"MatchingEventObservationMain".equals(main)) {
        throw new IllegalArgumentException("invalid Kafka command observation boundary");
      }
      arguments.add("--commands-before");
      arguments.add(json.writeValueAsString(commandsBefore));
    }
    final String output = target.client().execute("", budget.remaining(Duration.ofSeconds(75)),
        arguments.toArray(String[]::new)).checked();
    final JsonNode value = json.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
        .readTree(output);
    budget.remaining();
    if (value == null || !value.isObject()) {
      throw new IOException("Kafka observer did not return a JSON object");
    }
    return value;
  }
}
