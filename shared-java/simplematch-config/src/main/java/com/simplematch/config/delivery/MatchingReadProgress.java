package com.simplematch.config.delivery;

import java.util.Map;

/** Immutable observation of an active, verified Matching source's durable next positions. */
public record MatchingReadProgress(String sourceTopicId, Map<Integer, Long> durableNextOffsets) {
  /** Owns the complete verified position map independently of subsequent listener activity. */
  public MatchingReadProgress {
    if (sourceTopicId == null || sourceTopicId.isBlank()) {
      throw new IllegalArgumentException("Matching topic identity is required");
    }
    durableNextOffsets = Map.copyOf(durableNextOffsets);
    if (durableNextOffsets.isEmpty()
        || durableNextOffsets.entrySet().stream()
            .anyMatch(entry -> entry.getKey() < 0 || entry.getValue() < 0)) {
      throw new IllegalArgumentException("Invalid verified Matching positions");
    }
  }
}
