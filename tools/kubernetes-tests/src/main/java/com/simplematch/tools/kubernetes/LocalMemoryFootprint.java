package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;

/** Kubernetes container/init-container effective requests and limits. */
final class LocalMemoryFootprint {
  private LocalMemoryFootprint() {}

  static LocalMemoryBudget.Footprint of(JsonNode spec, boolean strict) {
    if (!spec.isObject() || !spec.path("containers").isArray()
        || spec.path("containers").isEmpty()) {
      throw new IllegalStateException("Pod has no declared application containers");
    }
    long appLimit = 0;
    long appRequest = 0;
    long initLimit = 0;
    long initRequest = 0;
    long runningSidecarLimit = 0;
    long runningSidecarRequest = 0;
    for (var container : spec.path("containers")) {
      final var pair = limits(container, strict);
      appLimit = Math.addExact(appLimit, pair.limitBytes());
      appRequest = Math.addExact(appRequest, pair.requestBytes());
    }
    for (var container : spec.path("initContainers")) {
      final var pair = limits(container, strict);
      if ("Always".equals(container.path("restartPolicy").asText())) {
        appLimit = Math.addExact(appLimit, pair.limitBytes());
        appRequest = Math.addExact(appRequest, pair.requestBytes());
        runningSidecarLimit = Math.addExact(runningSidecarLimit, pair.limitBytes());
        runningSidecarRequest = Math.addExact(runningSidecarRequest, pair.requestBytes());
      } else {
        initLimit = Math.max(initLimit,
            Math.addExact(runningSidecarLimit, pair.limitBytes()));
        initRequest = Math.max(initRequest,
            Math.addExact(runningSidecarRequest, pair.requestBytes()));
      }
    }
    return new LocalMemoryBudget.Footprint(Math.max(appRequest, initRequest),
        Math.max(appLimit, initLimit));
  }

  private static LocalMemoryBudget.Footprint limits(JsonNode container, boolean strict) {
    final String name = LocalMemoryBudget.required(container.path("name"), "container name");
    final String request = container.at("/resources/requests/memory").asText();
    final String limit = container.at("/resources/limits/memory").asText();
    requireMemoryEnvelope(name, request, limit, strict);
    final long requestBytes = request.isBlank() ? 0 : LocalMemoryBudget.bytes(request);
    final long limitBytes = limit.isBlank() ? 0 : LocalMemoryBudget.bytes(limit);
    if (strict && (limitBytes == 0 || requestBytes > limitBytes)) {
      throw new IllegalStateException("Invalid Local container memory envelope: " + name);
    }
    return new LocalMemoryBudget.Footprint(requestBytes, limitBytes);
  }

  private static void requireMemoryEnvelope(String name, String request, String limit,
      boolean strict) {
    if (strict && (request.isBlank() || limit.isBlank())) {
      throw new IllegalStateException("Local container lacks memory request or limit: " + name);
    }
  }
}
