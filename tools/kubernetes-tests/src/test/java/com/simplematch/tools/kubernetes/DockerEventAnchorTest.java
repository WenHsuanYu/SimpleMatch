package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import org.junit.jupiter.api.Test;

/** Exact Docker volume identity is a prerequisite for destructive anchor cleanup. */
class DockerEventAnchorTest {
  private static final String RUN_ID = "e8455f0e-9f33-48de-96b9-343f12876b04";
  private static final String NAME = "simplematch-event-" + RUN_ID;
  private static final String CREATED_AT = "2026-12-04T11:00:00Z";
  private static final ObjectMapper JSON = new ObjectMapper();

  @Test
  void permitsOnlyTheSameCreatedRunOwnedVolume() {
    assertEquals(
        CREATED_AT,
        DockerEventAnchor.requireVolumeIdentity(
            volume(NAME, RUN_ID, CREATED_AT), NAME, RUN_ID, null));
    assertEquals(
        CREATED_AT,
        DockerEventAnchor.requireVolumeIdentity(
            volume(NAME, RUN_ID, CREATED_AT), NAME, RUN_ID, CREATED_AT));
    assertThrows(
        IllegalStateException.class,
        () ->
            DockerEventAnchor.requireVolumeIdentity(
                volume(NAME, RUN_ID, "2026-12-04T11:01:00Z"), NAME, RUN_ID, CREATED_AT));
    assertThrows(
        IllegalStateException.class,
        () ->
            DockerEventAnchor.requireVolumeIdentity(
                volume(NAME, "foreign-run", CREATED_AT), NAME, RUN_ID, CREATED_AT));
    assertThrows(
        IllegalStateException.class,
        () ->
            DockerEventAnchor.requireVolumeIdentity(
                volume("foreign-volume", RUN_ID, CREATED_AT), NAME, RUN_ID, CREATED_AT));
  }

  @Test
  void refusesMissingOrUnusableNativeCreationTimestamps() {
    for (String createdAt : List.of("", "not-a-timestamp", "0001-01-01T00:00:00Z")) {
      assertThrows(
          IllegalStateException.class,
          () ->
              DockerEventAnchor.requireVolumeIdentity(
                  volume(NAME, RUN_ID, createdAt), NAME, RUN_ID, null));
    }
    assertThrows(
        IllegalStateException.class,
        () ->
            DockerEventAnchor.requireVolumeIdentity(
                JSON.valueToTree(List.of()), NAME, RUN_ID, null));
  }

  @Test
  void rejectsSeededMutationsOfEveryRequiredOwnershipField() {
    final var random = new SplittableRandom(0x5eafB00CL);
    for (int trial = 0; trial < 192; trial++) {
      final JsonNode inspected = volume(NAME, RUN_ID, CREATED_AT);
      final var entry = (ObjectNode) inspected.get(0);
      switch (random.nextInt(6)) {
        case 0 -> entry.put("Name", "replaced-" + trial);
        case 1 -> entry.put("Driver", "foreign");
        case 2 -> ((ObjectNode) entry.path("Labels")).put("simplematch.run", "foreign-" + trial);
        case 3 -> entry.put("CreatedAt", "invalid-" + trial);
        case 4 -> entry.remove("Labels");
        case 5 -> ((ArrayNode) inspected).add(entry.deepCopy());
        default -> throw new AssertionError("unreachable mutation");
      }
      assertThrows(
          IllegalStateException.class,
          () -> DockerEventAnchor.requireVolumeIdentity(inspected, NAME, RUN_ID, CREATED_AT));
    }
  }

  private static JsonNode volume(String name, String runId, String createdAt) {
    return JSON.valueToTree(
        List.of(
            Map.of(
                "Name",
                name,
                "Driver",
                "local",
                "CreatedAt",
                createdAt,
                "Labels",
                Map.of("simplematch.run", runId))));
  }
}
