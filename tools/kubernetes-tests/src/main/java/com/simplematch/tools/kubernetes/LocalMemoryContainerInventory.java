package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.HashSet;
import java.util.Set;

/** Matches runtime container statuses to exact Pod declarations. */
final class LocalMemoryContainerInventory {
  private LocalMemoryContainerInventory() {}

  static boolean complete(JsonNode statuses, JsonNode declared) {
    return statuses.isArray() && declared.isArray() && !statuses.isEmpty()
        && statuses.size() == declared.size();
  }

  static Set<String> declaredNames(JsonNode declared) {
    final var names = new HashSet<String>();
    for (var container : declared) {
      names.add(container.path("name").asText());
    }
    return names;
  }

  static boolean validLiveContainer(JsonNode status, Set<String> names) {
    return names.remove(status.path("name").asText())
        && status.path("containerID").asText().matches("containerd://[0-9a-f]{64}")
        && status.path("state").has("running");
  }
}
