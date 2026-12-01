package com.simplematch.tools.dependencies;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.annotation.JsonValue;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.POJONode;
import java.io.IOException;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CdcRunEvidenceTest {
  private final ObjectMapper mapper = new ObjectMapper();

  @TempDir Path directory;

  @Test
  void largeDirtyGitWorktreeDoesNotBlockSourceIdentification() throws Exception {
    final Path repository = Files.createDirectory(directory.resolve("repository"));
    final Process init = new ProcessBuilder("git", "init", "-q", repository.toString()).start();
    assertEquals(0, init.waitFor());
    final String suffix = "x".repeat(110);
    for (int index = 0; index < 700; index++) {
      Files.createFile(repository.resolve("untracked-" + index + "-" + suffix));
    }
    assertTrue(CdcRunEvidence.isWorktreeDirty(repository));
  }

  @Test
  void failedProgressSerializationPreservesLastCompleteReport() throws Exception {
    final var evidence = new CdcRunEvidence(directory,
        mapper.createObjectNode().put("run_id", "atomicity"), "fixture-network");
    evidence.recoveryPhase("baseline", mapper.createObjectNode().put("complete", true));
    final var progress = directory.resolve("progress.json");
    final byte[] previous = Files.readAllBytes(progress);

    final var invalid = mapper.createObjectNode();
    invalid.set("failure", new POJONode(new FailingValue()));
    assertThrows(IOException.class, () -> evidence.recoveryPhase("new_observation", invalid));

    assertArrayEquals(previous, Files.readAllBytes(progress));
    assertTrue(mapper.readTree(progress.toFile()).path("recovery_phases")
        .path("baseline").path("complete").asBoolean());
    try (var paths = Files.list(directory)) {
      assertEquals(1, paths.count(), "Failed publication left a temporary file");
    }

    evidence.recoveryPhase("next_observation", mapper.createObjectNode().put("complete", true));
    final var phases = mapper.readTree(progress.toFile()).path("recovery_phases");
    assertTrue(phases.path("baseline").path("complete").asBoolean());
    assertTrue(phases.path("next_observation").path("complete").asBoolean());
    assertTrue(phases.path("new_observation").isMissingNode());
  }

  @Test
  void cleanupFailureDoesNotReplacePrimarySerializationFailure() throws Exception {
    final var evidence = new CdcRunEvidence(directory,
        mapper.createObjectNode().put("run_id", "cleanup"), "fixture-network");
    evidence.recoveryPhase("baseline", mapper.createObjectNode().put("complete", true));
    final var progress = directory.resolve("progress.json");
    final byte[] previous = Files.readAllBytes(progress);
    final var invalid = mapper.createObjectNode();
    invalid.set("failure", new POJONode(new CleanupBlockingValue(directory)));

    final var failure = assertThrows(JsonMappingException.class,
        () -> evidence.recoveryPhase("invalid", invalid));
    assertTrue(failure.getMessage().contains("Injected primary serialization failure"));
    assertTrue(java.util.Arrays.stream(failure.getSuppressed())
        .anyMatch(DirectoryNotEmptyException.class::isInstance));
    assertArrayEquals(previous, Files.readAllBytes(progress));
    evidence.recoveryPhase("next", mapper.createObjectNode().put("complete", true));
    assertTrue(mapper.readTree(progress.toFile()).path("recovery_phases")
        .path("invalid").isMissingNode());
  }

  @Test
  void callerMutationCannotRewriteCapturedEvidence() throws Exception {
    final var initial = mapper.createObjectNode().put("run_id", "original");
    final var capture = mapper.createObjectNode().put("slot", "original");
    final var assignments = mapper.createArrayNode().add("original");
    final var observation = mapper.createObjectNode().put("sequence", 1);
    final var evidence = new CdcRunEvidence(directory, initial, "fixture-network");
    evidence.capture(capture);
    evidence.projectionAssignments(assignments);
    initial.put("run_id", "changed");
    capture.put("slot", "changed");
    assignments.add("changed");
    evidence.recoveryPhase("baseline", observation);

    observation.put("sequence", 2);
    evidence.recoveryPhase("next", mapper.createObjectNode().put("complete", true));

    final var persisted = mapper.readTree(directory.resolve("progress.json").toFile());
    assertEquals("original", persisted.path("run_id").asText());
    assertEquals("original", persisted.path("capture_boundary").path("slot").asText());
    assertEquals(1, persisted.path("projection_assignments").size());
    assertEquals(1, persisted.path("recovery_phases").path("baseline").path("sequence").asInt());
  }

  @Test
  void successfulProgressReplacementContainsAllCompletePhases() throws Exception {
    final var evidence = new CdcRunEvidence(directory,
        mapper.createObjectNode().put("run_id", "replacement"), "fixture-network");
    evidence.recoveryPhase("baseline", mapper.createObjectNode().put("sequence", 1));
    evidence.recoveryPhase("broker_leader_outage",
        mapper.createObjectNode().put("sequence", 2));

    final var persisted = mapper.readTree(directory.resolve("progress.json").toFile());
    assertEquals(1, persisted.path("recovery_phases").path("baseline")
        .path("sequence").asInt());
    assertEquals(2, persisted.path("recovery_phases").path("broker_leader_outage")
        .path("sequence").asInt());
  }

  private static final class FailingValue {
    @JsonValue
    String fail() throws IOException {
      throw new IOException("Injected serializer failure");
    }
  }

  private record CleanupBlockingValue(Path directory) {
    @JsonValue
    String fail() throws IOException {
      final Path pending;
      try (var paths = Files.list(directory)) {
        pending = paths.filter(path -> !path.equals(directory.resolve("progress.json")))
            .findFirst().orElseThrow();
      }
      // Replace the owned pending file with a non-empty directory while serialization is open.
      Files.delete(pending);
      Files.createDirectory(pending);
      Files.writeString(pending.resolve("occupied"), "fixture");
      throw new IOException("Injected primary serialization failure");
    }
  }
}
