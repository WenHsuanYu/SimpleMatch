package com.simplematch.config;

import com.fasterxml.uuid.Generators;
import com.fasterxml.uuid.impl.TimeBasedEpochGenerator;
import java.util.UUID;

/** Generates RFC 9562 UUIDv7 identifiers for SimpleMatch services. */
public final class SimpleMatchUuids {
  private static final TimeBasedEpochGenerator GENERATOR = Generators.timeBasedEpochGenerator();

  private SimpleMatchUuids() {}

  /** Generates a time-ordered UUIDv7 value. */
  public static UUID uuidV7() {
    return GENERATOR.generate();
  }
}
