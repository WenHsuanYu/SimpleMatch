package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Optional;

/** Bounded read-only queries through the run's loopback Grafana forward. */
record KubernetesDiagnosticHttp(HttpClient http, int port, OperationBudget budget) {
  private static final ObjectMapper JSON = new ObjectMapper();

  JsonNode get(String path) throws Exception {
    return find(path).orElseThrow(() -> new IOException("Missing diagnostic resource: " + path));
  }

  Optional<JsonNode> find(String path) throws Exception {
    final var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
        .timeout(budget.remaining(Duration.ofSeconds(5))).GET().build();
    final var response = http.send(request, HttpResponse.BodyHandlers.limiting(
        HttpResponse.BodyHandlers.ofByteArray(), 2 * 1024 * 1024));
    if (response.statusCode() == 404) {
      return Optional.empty();
    }
    if (response.statusCode() != 200) {
      throw new IOException("Grafana diagnostic request failed: " + path
          + ", HTTP " + response.statusCode());
    }
    final var body = JSON.readTree(response.body());
    if (body == null || !body.isObject()) {
      throw new IOException("Expected a diagnostic JSON object: " + path);
    }
    return Optional.of(body);
  }
}
