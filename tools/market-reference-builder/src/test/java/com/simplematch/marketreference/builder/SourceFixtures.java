package com.simplematch.marketreference.builder;

import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.EnumMap;
import java.util.Map;

/** Deterministic official-source fixture loader shared by builder unit tests. */
final class SourceFixtures {
  private SourceFixtures() {}

  static MarketDataSources load(Class<?> owner, Instant retrievedAt) throws IOException {
    final Map<SourceType, RetrievedSource> documents =
        new EnumMap<>(SourceType.class);
    for (SourceType sourceType : SourceType.values()) {
      documents.put(sourceType, source(owner, sourceType, retrievedAt));
    }
    return new MarketDataSources(documents);
  }

  private static RetrievedSource source(
      Class<?> owner, SourceType sourceType, Instant retrievedAt) throws IOException {
    final String resourceName = "/official-sources/" + sourceType.fixtureFileName();
    try (InputStream input = owner.getResourceAsStream(resourceName)) {
      if (input == null) {
        throw new IOException("missing fixture resource: " + resourceName);
      }
      return new RetrievedSource(
          sourceType, sourceType.endpoint(), retrievedAt, input.readAllBytes());
    }
  }
}
