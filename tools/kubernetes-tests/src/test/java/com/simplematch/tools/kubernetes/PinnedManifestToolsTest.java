package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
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
}
