package com.simplematch.tools.dependencies;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

/** Uses the actual Connect REST interface with bounded waits and state-only diagnostics. */
final class CdcConnect {
  private final String base;
  private final HttpClient client =
      HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
  private final ObjectMapper mapper = new ObjectMapper();

  CdcConnect(String base) {
    this.base = base;
  }

  void register(CdcOwner owner, PostgreSQLContainer postgres, String username, String password)
      throws Exception {
    register(owner.service, postgres, username, password);
  }

  private void register(String service, PostgreSQLContainer postgres, String username,
      String password) throws Exception {
    final JsonNode document = configuration(service, postgres, username, password);
    final String connector = document.path("name").asString();
    request("PUT", "/connectors/" + connector + "/config", document.path("config").toString());
    awaitState(connector, "RUNNING");
  }

  private JsonNode configuration(String service, PostgreSQLContainer postgres, String username,
      String password) throws Exception {
    final JsonNode document = mapper.readTree(FlywayOwners.root()
        .resolve("deploy/k8s/base/cdc/" + service + "-outbox-connector.json").toFile());
    final ObjectNode configuration = (ObjectNode) document.get("config");
    configuration
        .put("database.hostname", "postgres")
        .put("database.port", "5432")
        .put("database.user", username)
        .put("database.password", password)
        .put("database.dbname", postgres.getDatabaseName())
        .put("database.sslmode", "disable")
        .remove("database.sslrootcert");
    return document;
  }

  void pause(CdcOwner owner) throws Exception {
    request("PUT", "/connectors/" + owner.connector() + "/pause", "");
    awaitState(owner, "PAUSED");
  }

  void stop(CdcOwner owner) throws Exception {
    request("PUT", "/connectors/" + owner.connector() + "/stop", "");
    awaitStopped(owner.connector());
  }

  void resume(CdcOwner owner) throws Exception {
    request("PUT", "/connectors/" + owner.connector() + "/resume", "");
    awaitState(owner, "RUNNING");
  }

  private void awaitStopped(String connector) throws Exception {
    final Instant deadline = Instant.now().plusSeconds(90);
    String last = "unavailable";
    while (Instant.now().isBefore(deadline)) {
      final var response = status(connector);
      last = response.path("connector").path("state").asString("unavailable");
      if ("STOPPED".equals(last)
          && response.path("tasks").isArray()
          && response.path("tasks").isEmpty()) {
        return;
      }
      Thread.sleep(250);
    }
    throw new IllegalStateException(
        "Connector " + connector + " did not reach STOPPED with zero tasks. Last state: "
            + last + ".");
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
      last = response.path("connector").path("state").asString("unavailable");
      boolean tasksMatch = response.path("tasks").isArray() && !response.path("tasks").isEmpty();
      for (JsonNode task : response.path("tasks")) {
        tasksMatch &= task.path("state").asString().equals(expected);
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

  /** Reads only non-secret properties that identify this connector's capture contract. */
  JsonNode captureConfiguration(String connector) throws Exception {
    final var current = mapper.readTree(request("GET", "/connectors/" + connector + "/config", ""));
    final var result = mapper.createObjectNode();
    for (String key : List.of(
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
      throw new IOException(
          "Connect request failed with HTTP " + response.statusCode() + ".");
    }
    assertTrue(
        response.statusCode() >= 200 && response.statusCode() < 300,
        () -> "Connect " + method + " " + path + " returned HTTP " + response.statusCode());
    return response.body();
  }
}
