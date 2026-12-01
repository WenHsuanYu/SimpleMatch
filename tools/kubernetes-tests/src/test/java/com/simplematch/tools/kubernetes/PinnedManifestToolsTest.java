package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URI;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/** Keeps transient GitHub asset failures from silently weakening manifest input integrity. */
@Tag("manifest")
class PinnedManifestToolsTest {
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

  private static String optionValue(List<String> command, String option) {
    final int index = command.indexOf(option);
    assertTrue(index > 0 && index + 1 < command.size(), "missing value for " + option);
    return command.get(index + 1);
  }
}
