package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;

/** Runs the existing typed verifier and observes storage facts for Jupiter's cross-layer checks. */
final class RiskCommandProbe {
  private final KubernetesSettings settings;
  private final KubernetesPrerequisites inputs;
  private final KubernetesScenarioTarget target;
  private final ObjectMapper json = new ObjectMapper();

  RiskCommandProbe(KubernetesSettings settings, KubernetesPrerequisites inputs,
      KubernetesScenarioTarget target) {
    this.settings = settings;
    this.inputs = inputs;
    this.target = target;
  }

  Facts execute() throws Exception {
    final UUID accountId = UUID.randomUUID();
    final var postgres = new KubernetesPostgres(target);
    final var variables = Map.of("account_id", accountId.toString(), "trading_day",
        settings.day().toString(), "now_ms", Long.toString(System.currentTimeMillis()));
    sql(postgres, "account-buy.sql", variables);
    target.create(KubernetesDocuments.data("ConfigMap", "risk-matching-e2e-run", Map.of(
        "SIMPLEMATCH_RM1_TRADING_DAY", settings.day().toString(),
        "SIMPLEMATCH_RM1_ACCOUNT_ID", accountId.toString(), "SIMPLEMATCH_RM1_SIDE", "BUY",
        "SIMPLEMATCH_RM1_RUN_ID", target.run().runId(), "SIMPLEMATCH_RM1_TIMEOUT_SECONDS", "90")));
    final var jobs = KubernetesProfile.renderDocuments(settings.root(),
        settings.dockerContext().commands(settings.root()), "risk-verifier-oci-artifact");
    if (jobs.size() != 1) {
      throw new IllegalStateException("expected one Risk verifier Job");
    }
    target.create(jobs.getFirst());
    final var observation = completedObservation(
        target.client(), "risk-matching-e2e-verifier", target.run());
    final Path evidence = Files.createDirectory(
        target.run().evidence().resolve("verifier"));
    Files.writeString(evidence.resolve("observation.json"), json.writeValueAsString(observation));
    final JsonNode request = observation.required("request");
    final var command = Map.of("command_id", UUID.fromString(
        request.path("commandId").asText()).toString());
    final JsonNode admission = json.readTree(sql(postgres, "admission.sql", command));
    final JsonNode outbox = json.readTree(sql(postgres, "outbox.sql", command));
    final var expected = json.valueToTree(Map.of("accountId", accountId.toString(),
        "tradingDay", settings.day().toString(), "runId", target.run().runId(),
        "artifactContentSha256", inputs.input().artifact().identity().contentSha256()));
    return new Facts(expected, observation.required("selected"), admission, outbox,
        observation.required("outcome"), request, observation.required("record"));
  }

  /** Reads business facts only after the native non-retrying Job completes successfully. */
  static JsonNode completedObservation(KubernetesClient client, String job,
      VerificationContext run) throws Exception {
    final var pods = KubernetesJobs.awaitComplete(client, job, run).required("items");
    if (!pods.isArray() || pods.size() != 1) {
      throw new IllegalStateException("Risk verifier Job must have exactly one completed Pod");
    }
    final var pod = pods.get(0);
    final String name = pod.at("/metadata/name").asText();
    if (name.isBlank() || !"Succeeded".equals(pod.at("/status/phase").asText())) {
      throw new IllegalStateException("Risk verifier Pod did not complete successfully");
    }
    final String logs = client.execute("", Duration.ofSeconds(30),
        "logs", name, "--container", "verifier").checked();
    final var lines = logs.lines().filter(line -> line.startsWith("{\"rm1Observation\":")).toList();
    if (lines.size() != 1) {
      throw new IllegalStateException("Risk verifier must emit exactly one business observation");
    }
    final JsonNode envelope = new ObjectMapper()
        .reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(lines.getFirst());
    final var observation = envelope.required("rm1Observation");
    for (String field : java.util.List.of("selected", "request", "outcome", "record")) {
      if (!observation.path(field).isObject()) {
        throw new IllegalStateException("Risk verifier observation lacks " + field);
      }
    }
    return observation;
  }

  private String sql(KubernetesPostgres postgres, String resource,
      Map<String, String> variables) throws Exception {
    final String statement;
    try (var stream = java.util.Objects.requireNonNull(RiskCommandProbe.class
        .getResourceAsStream("/risk-command/" + resource), "missing SQL fixture")) {
      statement = new String(stream.readAllBytes(), StandardCharsets.UTF_8);
    }
    return postgres.execute(statement, variables);
  }

  record Facts(JsonNode expected, JsonNode selected, JsonNode admission, JsonNode outbox,
      JsonNode outcome, JsonNode request, JsonNode record) {}
}
