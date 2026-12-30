package com.simplematch.marketreference.builder;

import java.util.EnumMap;
import java.util.Map;
import java.util.Objects;

/** Complete bounded set of official documents consumed by one offline build. */
public record MarketDataSources(
    Map<SourceType, RetrievedSource> documents) {
  /** Requires exactly one correctly labelled document for every required official source. */
  public MarketDataSources {
    Objects.requireNonNull(documents, "official source documents are required");
    final Map<SourceType, RetrievedSource> copied =
        new EnumMap<>(SourceType.class);
    copied.putAll(documents);
    for (SourceType sourceType : SourceType.values()) {
      final RetrievedSource source = copied.get(sourceType);
      if (source == null) {
        throw new MarketReferenceBuildException(
            "missing official source: " + sourceType.sourceId());
      }
      if (source.sourceType() != sourceType) {
        throw new MarketReferenceBuildException(
            "official source type does not match its document key");
      }
    }
    documents = Map.copyOf(copied);
  }

  /** Returns the source document for one required source type. */
  public RetrievedSource document(SourceType sourceType) {
    return documents.get(Objects.requireNonNull(sourceType, "source type is required"));
  }
}
