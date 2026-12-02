package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.simplematch.marketreference.MatchingTopologyProfile;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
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
    final String unique = "matching-events-page".equals(operation)
        ? "-" + java.util.UUID.randomUUID() : "";
    final var log = target.run().evidence().resolve(
        "kafka-" + operation + unique + "-forward.log");
    final JsonNode snapshot;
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
      final var response = http.send(request, HttpResponse.BodyHandlers.ofString());
      if (response.statusCode() != 200) {
        throw new IOException("Kafka " + operation
            + " observer returned HTTP " + response.statusCode());
      }
      snapshot = json.readTree(response.body());
      budget.remaining();
    }
    Files.delete(log); // Retain failed transport logs for diagnosis.
    return snapshot;
  }

  void invoke(String main, JsonNode command, long offset, String phase) throws Exception {
    invoke(main, command, offset, phase, null);
  }

  void invoke(String main, JsonNode command, long offset, String phase,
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
        "--timeout-seconds", "60", "--evidence-dir", "/tmp/" + phase,
        "--topology-profile", profile.name()));
    if (commandsBefore != null) {
      if (!"MatchingEventObservationMain".equals(main)
          || !phase.matches("[a-z0-9][a-z0-9-]{0,63}")) {
        throw new IllegalArgumentException("invalid Kafka command observation boundary");
      }
      final String source = json.writeValueAsString(commandsBefore);
      final String path = "/tmp/" + phase + "-commands-before.json";
      final String received = target.client().execute(source,
          budget.remaining(Duration.ofSeconds(15)),
          "exec", "-i", lifecycle.name(), "-c", "observer", "--", "tee", path).checked();
      if (!source.equals(received)) {
        throw new IllegalStateException("Kafka command boundary changed during Pod transfer");
      }
      Files.writeString(target.run().evidence().resolve(
          "matching-" + phase + "-commands-before.json"), source);
      arguments.add("--commands-before");
      arguments.add(path);
    }
    try {
      target.client().execute("", budget.remaining(Duration.ofSeconds(75)),
          arguments.toArray(String[]::new)).checked();
      budget.remaining();
    } catch (Exception | Error failure) {
      captureFailedObservation(phase, budget, failure);
      throw failure;
    }
  }

  /** Retains diagnostics after a failed observer without replacing the original failure. */
  private void captureFailedObservation(String phase, OperationBudget budget, Throwable failure) {
    for (String name : List.of("matching-event-observer-verdict.json",
        "matching-command-observation.json")) {
      try {
        final JsonNode recorded = target.client().readWithin(
            budget.remaining(Duration.ofSeconds(3)),
            "exec", lifecycle.name(), "-c", "observer", "--",
            "cat", "/tmp/" + phase + "/" + name);
        writeHostEvidence(target.run().evidence(), phase, name,
            json.writeValueAsString(recorded));
      } catch (Exception diagnosticFailure) {
        failure.addSuppressed(diagnosticFailure);
      }
    }
  }

  JsonNode result(String phase, String name) throws Exception {
    final var budget = OperationBudget.start(Duration.ofSeconds(45));
    lifecycle.requireAvailable(budget.remaining(Duration.ofSeconds(10)));
    final var value = target.client().readWithin(budget.remaining(Duration.ofSeconds(20)),
        "exec", lifecycle.name(), "-c", "observer", "--",
        "cat", "/tmp/" + phase + "/" + name);
    budget.remaining();
    writeHostEvidence(target.run().evidence(), phase, name, json.writeValueAsString(value));
    return value;
  }

  /** Keeps the existing event filename while independently retaining command evidence. */
  static void writeHostEvidence(Path evidence, String phase, String name, String value)
      throws IOException {
    final String suffix = switch (name) {
      case "matching-command-observation.json" -> "-command-observation";
      case "matching-event-observer-verdict.json" -> "-observer-verdict";
      default -> "";
    };
    Files.writeString(evidence.resolve("matching-" + phase + suffix + ".json"), value);
  }
}
