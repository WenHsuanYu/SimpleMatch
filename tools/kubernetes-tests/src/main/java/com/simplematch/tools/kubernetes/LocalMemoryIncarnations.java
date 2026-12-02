package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** Rejects live container replacement during a memory observation window. */
final class LocalMemoryIncarnations {
  private LocalMemoryIncarnations() {}

  static void requireSame(JsonNode before, JsonNode after) {
    if (!identities(before).equals(identities(after))) {
      throw new IllegalStateException("Pod incarnation changed during Local memory sample");
    }
  }

  private static Set<String> identities(JsonNode pods) {
    final var result = new HashSet<String>();
    for (var pod : pods.path("items")) {
      final String uid = pod.at("/metadata/uid").asText();
      if (uid.isBlank() || !result.add("pod:" + uid)) {
        throw new IllegalStateException("Missing or repeated Pod UID in memory sample");
      }
      for (String field : List.of("containerStatuses", "initContainerStatuses")) {
        collectStatuses(pod, uid, field, result);
      }
    }
    return result;
  }

  private static void collectStatuses(JsonNode pod, String uid, String field,
      Set<String> result) {
    for (var status : pod.path("status").path(field)) {
      final String container = status.path("name").asText();
      final String runtime = status.path("containerID").asText();
      if (container.isBlank() || !result.add(uid + ":" + field + ":"
          + container + ":" + runtime)) {
        throw new IllegalStateException("Container incarnation is ambiguous in memory sample");
      }
    }
  }
}
