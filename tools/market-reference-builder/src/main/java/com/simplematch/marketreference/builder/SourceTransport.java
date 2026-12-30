package com.simplematch.marketreference.builder;

/** Infrastructure boundary that retrieves an exact official source document. */
@FunctionalInterface
public interface SourceTransport {
  /** Retrieves one required official source document. */
  RetrievedSource retrieve(SourceType sourceType);
}
