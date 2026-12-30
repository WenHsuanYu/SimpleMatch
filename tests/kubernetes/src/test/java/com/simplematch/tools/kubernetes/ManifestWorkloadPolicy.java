package com.simplematch.tools.kubernetes;

import java.util.Set;
import java.util.stream.StreamSupport;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.MappingIterator;
import tools.jackson.dataformat.yaml.YAMLMapper;

/** Requires basic controller health observation that Kubernetes schemas leave optional. */
final class ManifestWorkloadPolicy {
  private static final YAMLMapper YAML = YAMLMapper.shared();

  private ManifestWorkloadPolicy() {}

  static void validate(String rendered) throws Exception {
    try (MappingIterator<JsonNode> docs = YAML.readerFor(JsonNode.class).readValues(rendered)) {
      while (docs.hasNext()) {
        final JsonNode resource = docs.next();
        if (resource == null || resource.isNull()) {
          continue;
        }
        final String kind = resource.path("kind").asString();
        final String name = resource.path("metadata").path("name").asString();
        final var containers = resource.at("/spec/template/spec/containers");
        if (Set.of("Deployment", "StatefulSet").contains(kind)
            && StreamSupport.stream(containers.spliterator(), false)
                .noneMatch(container -> container.has("startupProbe")
                    && container.has("readinessProbe"))) {
          throw new IllegalArgumentException(
              kind + "/" + name + " requires startup and readiness probes");
        }
      }
    }
  }
}
