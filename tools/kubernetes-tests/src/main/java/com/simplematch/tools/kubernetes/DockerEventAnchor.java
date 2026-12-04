package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Locale;

/** A run-owned Docker volume whose create event proves the start of retained event history. */
final class DockerEventAnchor implements AutoCloseable {
  private final BoundedCommand commands;
  private final DockerIdentity docker;
  private final String runId;
  private final String name;
  private final Instant since;
  private final String createdAt;

  private DockerEventAnchor(
      BoundedCommand commands,
      DockerIdentity docker,
      String runId,
      String name,
      Instant since,
      String createdAt) {
    this.commands = commands;
    this.docker = docker;
    this.runId = runId;
    this.name = name;
    this.since = since;
    this.createdAt = createdAt;
  }

  static DockerEventAnchor create(BoundedCommand commands, DockerIdentity docker, String runId)
      throws Exception {
    final String name = "simplematch-event-" + runId;
    docker.requireCurrent(commands);
    final var existing =
        commands.run(
            docker.context().command("volume", "inspect", name), "", Duration.ofSeconds(15));
    if (existing.exitCode() == 0) {
      throw new IllegalStateException("Disposable Docker event anchor already exists: " + name);
    }
    if (!existing.error().toLowerCase(Locale.ROOT).contains("no such volume")) {
      existing.checked();
      throw new IllegalStateException("Cannot establish missing Docker event anchor");
    }
    final Instant since = Instant.now().minusSeconds(1);
    final String created =
        commands
            .run(
                docker
                    .context()
                    .command(
                        "volume",
                        "create",
                        "--driver",
                        "local",
                        "--label",
                        "simplematch.run=" + runId,
                        name),
                "",
                Duration.ofSeconds(30))
            .checked()
            .trim();
    if (!name.equals(created)) {
      throw new IllegalStateException("Docker returned an unexpected event anchor name");
    }
    // If identity cannot be established, fail closed rather than deleting a name-only resource.
    final String createdAt = requireOwned(commands, docker, runId, name, null);
    return new DockerEventAnchor(commands, docker, runId, name, since, createdAt);
  }

  String name() {
    return name;
  }

  Instant since() {
    return since;
  }

  private static String requireOwned(
      BoundedCommand commands,
      DockerIdentity docker,
      String runId,
      String name,
      String expectedCreatedAt)
      throws Exception {
    docker.requireCurrent(commands);
    final var inspected =
        new ObjectMapper()
            .readTree(
                commands
                    .run(
                        docker.context().command("volume", "inspect", name),
                        "",
                        Duration.ofSeconds(15))
                    .checked());
    return requireVolumeIdentity(inspected, name, runId, expectedCreatedAt);
  }

  static String requireVolumeIdentity(
      JsonNode inspected, String name, String runId, String expectedCreatedAt) {
    final String observedCreatedAt =
        inspected.isArray() && inspected.size() == 1
            ? inspected.get(0).path("CreatedAt").asText()
            : "";
    if (!inspected.isArray()
        || inspected.size() != 1
        || !name.equals(inspected.get(0).path("Name").asText())
        || !"local".equals(inspected.get(0).path("Driver").asText())
        || !runId.equals(inspected.get(0).path("Labels").path("simplematch.run").asText())
        || observedCreatedAt.isBlank()
        || (expectedCreatedAt != null && !expectedCreatedAt.equals(observedCreatedAt))) {
      throw new IllegalStateException("Docker event anchor identity changed");
    }
    try {
      if (!Instant.parse(observedCreatedAt).isAfter(Instant.EPOCH)) {
        throw new IllegalStateException("Docker event anchor has an unset creation timestamp");
      }
    } catch (DateTimeParseException invalid) {
      throw new IllegalStateException(
          "Docker event anchor has an invalid creation timestamp", invalid);
    }
    return observedCreatedAt;
  }

  @Override
  public void close() throws Exception {
    requireOwned(commands, docker, runId, name, createdAt);
    commands
        .run(docker.context().command("volume", "rm", name), "", Duration.ofSeconds(15))
        .checked();
  }
}
