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
  /** Writes JSON, its computed runtime identity and deployment payload under the given root. */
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
      final Path delivery = Files.createDirectory(staging.resolve("delivery"));
      Files.writeString(
          delivery.resolve("manifest.yaml"),
          finalArtifact.deliveryPlan().manifest(),
          StandardOpenOption.CREATE_NEW);
      if (finalArtifact.deliveryPlan().deliveryType() == ArtifactDeliveryType.OCI_DATA_IMAGE) {
        writeOciPayload(delivery, bytes, fingerprint);
      }
      if (Files.exists(day, LinkOption.NOFOLLOW_LINKS)) {
        throw new FileAlreadyExistsException(day.toString());
      }
      Files.move(staging, day, StandardCopyOption.ATOMIC_MOVE);
    } catch (IOException failure) {
      throw new MarketReferenceBuildException(
          "failed to publish daily artifact; inspect incomplete staging before retry", failure);
    }
  }

  private void writeOciPayload(Path delivery, byte[] bytes, String fingerprint)
      throws IOException {
    final Path oci = Files.createDirectory(delivery.resolve("oci-data-image"));
    final Path payload = Files.createDirectory(oci.resolve("payload"));
    Files.write(payload.resolve("market_reference.json"), bytes, StandardOpenOption.CREATE_NEW);
    Files.writeString(
        payload.resolve("market_reference.sha256"),
        fingerprint,
        StandardOpenOption.CREATE_NEW);
    Files.writeString(
        oci.resolve("Containerfile"),
        """
        ARG OCI_DATA_IMAGE_BASE
        FROM ${OCI_DATA_IMAGE_BASE}
        COPY payload/ /payload/
        COPY entrypoint.sh /entrypoint.sh
        ENTRYPOINT ["/entrypoint.sh"]
        """,
        StandardOpenOption.CREATE_NEW);
    Files.writeString(
        oci.resolve("entrypoint.sh"),
        """
        #!/bin/sh
        set -eu
        cp /payload/market_reference.json /market-reference/market_reference.json
        cp /payload/market_reference.sha256 /market-reference/market_reference.sha256
        """,
        StandardOpenOption.CREATE_NEW);
  }
}
