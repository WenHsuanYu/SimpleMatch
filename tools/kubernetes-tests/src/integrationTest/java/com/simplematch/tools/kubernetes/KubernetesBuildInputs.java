package com.simplematch.tools.kubernetes;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;

/** Prepares approved artifact and platform images for the selected scenario. */
public final class KubernetesBuildInputs {
  private KubernetesBuildInputs() {}

  /** Pulls tagged platform images for Kind import and builds the approved artifact image. */
  public static void main(String[] arguments) throws Exception {
    final var settings = KubernetesSettings.selected();
    if (!"true".equals(System.getenv("GITHUB_ACTIONS"))) {
      settings.dockerContext().requireLocalSocket(settings.root());
    }
    final var observed = KubernetesPrerequisites.observe(settings);
    pull(settings, observed);
    buildArtifactImage(settings, observed.input());
  }

  private static void buildArtifactImage(KubernetesSettings settings, KubernetesInput input)
      throws Exception {
    final Path context = Files.createTempDirectory("simplematch-artifact-image-");
    final Path artifact = context.resolve("market_reference.json");
    final Path checksum = context.resolve("market_reference.sha256");
    try {
      Files.write(artifact, input.artifactBytes(), StandardOpenOption.CREATE_NEW);
      Files.writeString(checksum, input.artifact().identity().contentSha256() + "\n",
          StandardOpenOption.CREATE_NEW);
      final var arguments = new ArrayList<>(List.of("build", "--platform", "linux/amd64"));
      if ("true".equals(System.getenv("GITHUB_ACTIONS"))) {
        arguments.add("--no-cache");
      }
      arguments.addAll(List.of("--file",
          settings.root().resolve("deploy/docker/market-reference-data.Dockerfile").toString(),
          "--tag", KubernetesImages.artifactImage(settings.tag()), context.toString()));
      settings.dockerContext().commands(settings.root()).run(
          settings.dockerContext().command(arguments.toArray(String[]::new)),
          "", java.time.Duration.ofMinutes(5)).checked();
    } finally {
      Files.deleteIfExists(checksum);
      Files.deleteIfExists(artifact);
      Files.delete(context);
    }
  }

  private static void pull(KubernetesSettings settings, KubernetesPrerequisites inputs)
      throws Exception {
    final var commands = settings.dockerContext().commands(settings.root());
    for (String reference : KubernetesImages.hostPullReferences(inputs.profile())) {
      commands.run(settings.dockerContext().command("pull", "--platform", "linux/amd64", reference),
          "", java.time.Duration.ofMinutes(5)).checked();
    }
  }

}
