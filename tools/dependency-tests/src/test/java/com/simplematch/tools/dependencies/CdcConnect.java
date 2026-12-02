package com.simplematch.tools.dependencies;

import static com.simplematch.tools.dependencies.MarketDataCdcPublication.CONNECTOR;
import static com.simplematch.tools.dependencies.MarketDataCdcPublication.RECOVERY_CONNECTOR;
import static com.simplematch.tools.dependencies.MarketDataCdcPublication.RECOVERY_PREFIX;
import static com.simplematch.tools.dependencies.MarketDataCdcPublication.RECOVERY_SLOT;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.regex.Pattern;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Uses the actual Connect REST interface with bounded waits and state-only diagnostics. */
final class CdcConnect {
  private static final Pattern HTTP_UNAVAILABLE =
      Pattern.compile("Connect request failed with HTTP ([0-9]{3})\\.");
  private final String base;
  private final HttpClient client =
      HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
  private final ObjectMapper mapper = new ObjectMapper();

  CdcConnect(String base) {
    this.base = base;
  }

  void register(CdcOwner owner, PostgreSQLContainer postgres) throws Exception {
    register(owner.service, postgres);
  }

  void register(CdcOwner owner, PostgreSQLContainer postgres, String username, String password)
      throws Exception {
    register(owner.service, postgres, username, password);
  }

  void register(String service, PostgreSQLContainer postgres) throws Exception {
    register(service, postgres, postgres.getUsername(), postgres.getPassword());
  }

  private void register(String service, PostgreSQLContainer postgres, String username,
      String password) throws Exception {
    final JsonNode document = configuration(service, postgres, username, password);
    final String connector = document.path("name").asText();
    request("PUT", "/connectors/" + connector + "/config", document.path("config").toString());
    awaitState(connector, "RUNNING");
  }

  private JsonNode configuration(String service, PostgreSQLContainer postgres) throws Exception {
    return configuration(service, postgres, postgres.getUsername(), postgres.getPassword());
  }

  private JsonNode configuration(String service, PostgreSQLContainer postgres, String username,
      String password) throws Exception {
    final JsonNode document = mapper.readTree(FlywayOwners.root()
        .resolve("deploy/compose/" + service + "-outbox-connector.json").toFile());
    final ObjectNode configuration = (ObjectNode) document.get("config");
    configuration
        .put("database.hostname", "postgres")
        .put("database.port", "5432")
        .put("database.user", username)
        .put("database.password", password)
        .put("database.dbname", postgres.getDatabaseName());
    return document;
  }

  /** Creates a distinct capture generation without overwriting the stopped connector or its offsets. */
  void registerMarketDataRecovery(PostgreSQLContainer postgres) throws Exception {
    requireStopped(CONNECTOR);
    final ObjectNode document = (ObjectNode) configuration("market-data-projection", postgres);
    document.put("name", RECOVERY_CONNECTOR);
    final ObjectNode configuration = (ObjectNode) document.get("config");
    configuration.put("name", RECOVERY_CONNECTOR)
        .put("topic.prefix", RECOVERY_PREFIX)
        .put("slot.name", RECOVERY_SLOT)
        .put("snapshot.mode", "initial")
        .put("publication.autocreate.mode", "disabled");
    request("POST", "/connectors", document.toString());
    awaitState(RECOVERY_CONNECTOR, "RUNNING");
  }

  /** Stops the original generation and waits for task removal rather than a PAUSED task. */
  void stopMarketData() throws Exception {
    request("PUT", "/connectors/" + CONNECTOR + "/stop", "");
    final Instant deadline = Instant.now().plusSeconds(90);
    while (Instant.now().isBefore(deadline)) {
      final var status = status(CONNECTOR);
      if ("STOPPED".equals(status.path("connector").path("state").asText())
          && status.path("tasks").isArray() && status.path("tasks").isEmpty()) {
        return;
      }
      Thread.sleep(250);
    }
    throw new IllegalStateException(
        "The original Market Data connector did not reach STOPPED with no tasks before the deadline.");
  }

  void requireStopped(String connector) throws Exception {
    final var status = status(connector);
    assertEquals("STOPPED", status.path("connector").path("state").asText());
    assertTrue(status.path("tasks").isArray() && status.path("tasks").isEmpty());
  }

  void pause(CdcOwner owner) throws Exception {
    request("PUT", "/connectors/" + owner.connector() + "/pause", "");
    awaitState(owner, "PAUSED");
  }

  void resume(CdcOwner owner) throws Exception {
    request("PUT", "/connectors/" + owner.connector() + "/resume", "");
    awaitState(owner, "RUNNING");
  }

  void awaitAll() throws Exception {
    for (CdcOwner owner : CdcOwner.values()) {
      awaitState(owner, "RUNNING");
    }
  }

  void awaitState(CdcOwner owner, String expected) throws Exception {
    awaitState(owner.connector(), expected);
  }

  void awaitState(String connector, String expected) throws Exception {
    final Instant deadline = Instant.now().plusSeconds(90);
    String last = "unavailable";
    while (Instant.now().isBefore(deadline)) {
      final var response = status(connector);
      last = response.path("connector").path("state").asText("unavailable");
      boolean tasksMatch = response.path("tasks").isArray() && !response.path("tasks").isEmpty();
      for (JsonNode task : response.path("tasks")) {
        tasksMatch &= task.path("state").asText().equals(expected);
      }
      if (last.equals(expected) && tasksMatch) {
        return;
      }
      Thread.sleep(250);
    }
    throw new IllegalStateException("Connector " + connector + " did not reach " + expected
        + " for the connector and all tasks. Last connector state: " + last + ".");
  }

  JsonNode offsets(CdcOwner owner) throws Exception {
    return offsets(owner.connector());
  }

  JsonNode offsets(String connector) throws Exception {
    return mapper
        .readTree(request("GET", "/connectors/" + connector + "/offsets", ""))
        .path("offsets");
  }

  /** Lists connector identities in this worker group without returning their configuration. */
  java.util.Set<String> connectorNames() throws Exception {
    final var response = mapper.readTree(request("GET", "/connectors", ""));
    assertTrue(response.isArray());
    final var names = new java.util.HashSet<String>();
    for (JsonNode connector : response) {
      assertTrue(connector.isTextual() && names.add(connector.asText()));
    }
    return java.util.Set.copyOf(names);
  }

  /** Reads only non-secret properties that identify this connector's capture contract. */
  JsonNode captureConfiguration(String connector) throws Exception {
    final var current = mapper.readTree(request("GET", "/connectors/" + connector + "/config", ""));
    final var result = mapper.createObjectNode();
    for (String key : java.util.List.of(
        "name", "connector.class", "database.user", "topic.prefix", "slot.name",
        "publication.name", "publication.autocreate.mode", "table.include.list",
        "snapshot.mode", "tasks.max")) {
      result.set(key, current.path(key));
    }
    return result;
  }

  JsonNode status(String connector) throws Exception {
    try {
      return statusStrict(connector);
    } catch (IOException unavailable) {
      return mapper.createObjectNode();
    }
  }

  /** Unmasked REST status for diagnostics; never includes the response body on HTTP failure. */
  JsonNode statusStrict(String connector) throws Exception {
    return mapper.readTree(request("GET", "/connectors/" + connector + "/status", ""));
  }

  /** Retains only HTTP status or transport exception type, never a response body or URL. */
  static String failureCategory(IOException unavailable) {
    final String message = unavailable.getMessage();
    if (message != null) {
      final var status = HTTP_UNAVAILABLE.matcher(message);
      if (status.matches()) {
        return "HTTP " + status.group(1);
      }
    }
    return unavailable.getClass().getSimpleName();
  }

  private String request(String method, String path, String body) throws Exception {
    final var request =
        HttpRequest.newBuilder(URI.create(base + path))
            .timeout(Duration.ofSeconds(10))
            .header("Content-Type", "application/json")
            .method(
                method,
                body.isEmpty()
                    ? HttpRequest.BodyPublishers.noBody()
                    : HttpRequest.BodyPublishers.ofString(body))
            .build();
    final var response = client.send(request, HttpResponse.BodyHandlers.ofString());
    if (response.statusCode() >= 500
        || (method.equals("GET")
            && (response.statusCode() == 404 || response.statusCode() == 409))) {
      throw new java.io.IOException(
          "Connect request failed with HTTP " + response.statusCode() + ".");
    }
    assertTrue(
        response.statusCode() >= 200 && response.statusCode() < 300,
        () -> "Connect " + method + " " + path + " returned HTTP " + response.statusCode());
    return response.body();
  }
}
