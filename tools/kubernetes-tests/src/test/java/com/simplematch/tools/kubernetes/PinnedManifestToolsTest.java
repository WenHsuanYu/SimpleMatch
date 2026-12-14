package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;

/** Keeps transient GitHub asset failures from silently weakening manifest input integrity. */
@Tag("manifest")
class PinnedManifestToolsTest {
  private static final List<String> TOOLS = List.of("kubeconform", "kustomize");
  private static final List<String> PLATFORMS =
      List.of("linux-amd64", "linux-arm64", "darwin-amd64", "darwin-arm64");
  private static final String SCHEMA = "service-v1.json";
  private static final String FIXTURE = "pinned executable content";

  @TempDir Path root;

  @Test
  void contentPinnedDownloadRetriesTransientFailuresWithoutUnsafeRedirects() {
    final URI source = URI.create(
        "https://github.com/yannh/kubeconform/releases/download/v0.8.0/kubeconform-linux-amd64.tar.gz");
    final Path destination = Path.of("/tmp/verified-download.tar.gz");

    final List<String> command = PinnedManifestTools.downloadCommand(source, destination);

    assertEquals("curl", command.getFirst());
    assertTrue(command.containsAll(List.of("--fail", "--location", "--retry-all-errors",
        "--retry-max-time", "--proto", "--proto-redir", "--header")));
    assertEquals("=https", optionValue(command, "--proto"));
    assertEquals("=https", optionValue(command, "--proto-redir"));
    assertEquals("Cache-Control: no-cache", optionValue(command, "--header"));
    assertEquals("3", optionValue(command, "--retry"));
    assertEquals("2", optionValue(command, "--retry-delay"));
    assertEquals("75", optionValue(command, "--retry-max-time"));
    assertEquals("20", optionValue(command, "--connect-timeout"));
    assertEquals("60", optionValue(command, "--max-time"));
    assertFalse(command.contains("--insecure"));
    assertEquals(source.toString(), command.getLast());
    assertEquals(destination.toString(), optionValue(command, "--output"));
  }

  @Test
  void warmCacheRestoresModifiedExecutableAndRejectsCorruptedInputs() throws Exception {
    final Cache cache = cachedInputs("fixture-revision");
    final Path executable = cache.directory().resolve("kubeconform");
    Files.writeString(executable, "modified");
    PinnedManifestTools.prepare(root, cache.inputs());
    assertEquals(FIXTURE, Files.readString(executable));
    assertTrue(Files.isExecutable(executable));

    final Path schema = cache.directory().resolve("schemas").resolve(SCHEMA);
    Files.writeString(schema, "{\"modified\":true}");
    assertThrows(IOException.class, () -> PinnedManifestTools.prepare(root, cache.inputs()));
    Files.writeString(schema, "{}");

    // A valid but different archive must fail the pin check, not just tar extraction.
    final Path alteredArchive = archive("modified");
    for (String platform : PLATFORMS) {
      Files.copy(alteredArchive, cache.directory().resolve("kubeconform-" + platform + ".tar.gz"),
          StandardCopyOption.REPLACE_EXISTING);
    }
    assertThrows(IOException.class, () -> PinnedManifestTools.prepare(root, cache.inputs()));
    assertEquals(FIXTURE, Files.readString(executable));
  }

  @Test
  void rejectsMalformedSchemaUrlEvenWithWarmCache() throws Exception {
    final Cache cache = cachedInputs("invalid revision");
    final var failure = assertThrows(IllegalArgumentException.class,
        () -> PinnedManifestTools.prepare(root, cache.inputs()));
    assertInstanceOf(URISyntaxException.class, failure.getCause());
  }

  @Test
  @ResourceLock(Resources.SYSTEM_PROPERTIES)
  void rejectsUnsupportedPlatformBeforeAcquiringTools() {
    final String architecture = System.getProperty("os.arch");
    try {
      System.setProperty("os.arch", "unsupported");
      final var failure = assertThrows(IllegalArgumentException.class,
          () -> PinnedManifestTools.prepare(root, new ObjectMapper().createObjectNode()));
      assertTrue(failure.getMessage().contains("Linux or macOS on amd64 or arm64"));
    } finally {
      System.setProperty("os.arch", architecture);
    }
  }

  private Cache cachedInputs(String schemaRevision) throws Exception {
    final Path archive = archive(FIXTURE);
    final ObjectNode inputs = new ObjectMapper().createObjectNode();
    inputs.put("schemaRevision", schemaRevision);
    inputs.put("kubernetesVersion", "1.36.1");
    inputs.putArray("customResourceExceptions");
    final ObjectNode toolInputs = inputs.putObject("tools");
    final String archivePin = sha256(Files.readAllBytes(archive));
    for (String tool : TOOLS) {
      final ObjectNode artifacts = toolInputs.putObject(tool);
      for (String platform : PLATFORMS) {
        artifacts.putObject(platform).put("url", "https://example.invalid/fixture.tar.gz")
            .put("sha256", archivePin);
      }
    }
    inputs.putObject("schemas").put(SCHEMA, sha256("{}".getBytes(StandardCharsets.UTF_8)));
    final Path directory = root.resolve("tools/kubernetes-tests/build/manifest-inputs")
        .resolve(sha256(inputs.toString().getBytes(StandardCharsets.UTF_8)));
    Files.createDirectories(directory.resolve("schemas"));
    Files.writeString(directory.resolve("schemas").resolve(SCHEMA), "{}");
    for (String tool : TOOLS) {
      for (String platform : PLATFORMS) {
        Files.copy(archive, directory.resolve(tool + "-" + platform + ".tar.gz"));
      }
    }
    return new Cache(directory, inputs);
  }

  private Path archive(String content) throws Exception {
    final Path archive = root.resolve("fixture.tar.gz");
    for (String tool : TOOLS) {
      Files.writeString(root.resolve(tool), content);
    }
    new BoundedCommand(root, Map.of()).run(
        List.of("tar", "-czf", archive.toString(), "kubeconform", "kustomize"),
        "", Duration.ofSeconds(30)).checked();
    return archive;
  }

  private static String sha256(byte[] bytes) throws Exception {
    return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
  }

  private record Cache(Path directory, JsonNode inputs) {}

  private static String optionValue(List<String> command, String option) {
    final int index = command.indexOf(option);
    assertTrue(index > 0 && index + 1 < command.size(), "missing value for " + option);
    return command.get(index + 1);
  }
}
