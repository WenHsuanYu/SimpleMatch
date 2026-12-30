package com.simplematch.tools.kubernetes;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import tools.jackson.databind.ObjectMapper;

/** Validates Kubernetes manifests by invoking kustomize and kubeconform. */
final class ManifestSchemas {

  private static final Duration COMMAND_TIMEOUT = Duration.ofMinutes(1);
  private static final ObjectMapper JSON = new ObjectMapper();
  private final Path root;
  private final String kubernetesVersion;
  private final String kustomizeBin;
  private final String kubeconformBin;

  private ManifestSchemas(
      Path root, String kubernetesVersion, String kustomizeBin, String kubeconformBin) {
    this.root = root;
    this.kubernetesVersion = kubernetesVersion;
    this.kustomizeBin = kustomizeBin;
    this.kubeconformBin = kubeconformBin;
  }

  static ManifestSchemas prepare(Path root) {
    final var inputs = JSON.readTree(root.resolve("config/manifest-check.json").toFile());
    return new ManifestSchemas(
        root,
        inputs.path("kubernetesVersion").asString(),
        System.getenv().getOrDefault("KUSTOMIZE_BIN", "kustomize"),
        System.getenv().getOrDefault("KUBECONFORM_BIN", "kubeconform"));
  }

  String renderDirectory(Path directory) throws Exception {
    final ProcessResult res = run(
        List.of(
            kustomizeBin, "build", directory.toString(),
            "--load-restrictor", "LoadRestrictionsNone"),
        "");
    if (res.exitCode() != 0) {
      throw new IllegalStateException(
          "kustomize build failed (" + res.exitCode() + "): " + res.stderr());
    }
    return res.stdout();
  }

  void validate(String rendered) throws Exception {
    final ProcessResult res = run(
        List.of(
            kubeconformBin, "-strict", "-summary", "-output", "json",
            "-kubernetes-version", kubernetesVersion),
        rendered);
    if (res.exitCode() != 0) {
      final String combined = res.stdout() + res.stderr();
      final String snippet = combined.substring(0, Math.min(8_000, combined.length()));
      throw new IllegalArgumentException("manifest schema validation failed: " + snippet);
    }
    final var summary = JSON.readTree(res.stdout()).path("summary");
    if (summary.path("valid").asInt() < 1 || summary.path("invalid").asInt() != 0
        || summary.path("errors").asInt() != 0 || summary.path("skipped").asInt() != 0) {
      throw new IllegalArgumentException(
          "manifest validation requires resources and no errors or skips");
    }
    ManifestWorkloadPolicy.validate(rendered);
  }

  private record ProcessResult(int exitCode, String stdout, String stderr) {}

  private ProcessResult run(List<String> command, String stdin)
      throws IOException, InterruptedException {
    final Process process = new ProcessBuilder(command).directory(root.toFile()).start();
    try (var out = process.getOutputStream()) {
      if (!stdin.isEmpty()) {
        out.write(stdin.getBytes(StandardCharsets.UTF_8));
      }
    }
    final String stdout = new String(
        process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    final String stderr = new String(
        process.getErrorStream().readAllBytes(), StandardCharsets.UTF_8);
    if (!process.waitFor(COMMAND_TIMEOUT.toSeconds(), TimeUnit.SECONDS)) {
      process.destroyForcibly();
      throw new IllegalStateException("Command timed out: " + command);
    }
    return new ProcessResult(process.exitValue(), stdout, stderr);
  }
}
