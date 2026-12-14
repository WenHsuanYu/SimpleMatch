package com.simplematch.marketreference.builder;

import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Objects;

/** Persists one deployable Local artifact per day without replacing an existing version. */
public final class DailyArtifactStore {
  /** Writes the canonical JSON and its computed runtime identity under the given root. */
  public void write(Path outputRoot, FinalArtifact finalArtifact) {
    Objects.requireNonNull(outputRoot, "daily output root is required");
    Objects.requireNonNull(finalArtifact, "daily final artifact is required");
    final Path day = outputRoot.resolve(finalArtifact.identity().tradingDay().toString());
    final Path staging = outputRoot.resolve("." + day.getFileName() + ".staging");
    if (Files.exists(day, LinkOption.NOFOLLOW_LINKS)) {
      throw new MarketReferenceBuildException("daily artifact already exists for trading day");
    }
    try {
      Files.createDirectories(outputRoot);
      Files.createDirectory(staging);
    } catch (FileAlreadyExistsException conflict) {
      throw new MarketReferenceBuildException(
          "daily artifact staging already exists; inspect the unfinished build", conflict);
    } catch (IOException failure) {
      throw new MarketReferenceBuildException("failed to create daily artifact staging", failure);
    }
    try {
      final byte[] bytes = finalArtifact.artifactBytes();
      final String fingerprint = finalArtifact.identity().contentSha256() + '\n';
      Files.write(staging.resolve("market_reference.json"), bytes, StandardOpenOption.CREATE_NEW);
      Files.writeString(
          staging.resolve("market_reference.sha256"), fingerprint, StandardOpenOption.CREATE_NEW);
      if (Files.exists(day, LinkOption.NOFOLLOW_LINKS)) {
        throw new FileAlreadyExistsException(day.toString());
      }
      Files.move(staging, day, StandardCopyOption.ATOMIC_MOVE);
    } catch (IOException failure) {
      throw new MarketReferenceBuildException(
          "failed to publish daily artifact; inspect incomplete staging before retry", failure);
    }
  }

}
