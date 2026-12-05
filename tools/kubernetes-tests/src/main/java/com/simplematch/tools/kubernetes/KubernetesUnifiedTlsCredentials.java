package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Map;

/** Creates one run's mutually trusted gRPC server/client identities in a private directory. */
final class KubernetesUnifiedTlsCredentials {
  private KubernetesUnifiedTlsCredentials() {}

  static void provision(KubernetesScenarioTarget target) throws Exception {
    final Path directory = Files.createTempDirectory("simplematch-umd-tls-");
    Files.setPosixFilePermissions(directory, PosixFilePermissions.fromString("rwx------"));
    try {
      createIdentity(directory, "server", "serverAuth");
      createIdentity(directory, "client", "clientAuth");
      target.create(secret("unified-market-data-grpc-tls", directory,
          "server", "client"));
      target.create(secret("unified-market-data-grpc-client", directory,
          "client", "server"));
    } finally {
      for (var name : List.of("server.crt", "server.key", "client.crt", "client.key")) {
        Files.deleteIfExists(directory.resolve(name));
      }
      Files.delete(directory);
    }
  }

  static Client client(KubernetesScenarioTarget target) throws Exception {
    final JsonNode secret = target.client().read("get", "secret",
        "unified-market-data-grpc-client", "-o", "json");
    if (!target.run().runId().equals(secret.path("metadata").path("labels")
        .path(OwnedNamespace.OWNER_LABEL).asText())) {
      throw new IllegalStateException("Unified gRPC client trust is not owned by this run");
    }
    final Path directory = Files.createTempDirectory("simplematch-umd-client-");
    Files.setPosixFilePermissions(directory, PosixFilePermissions.fromString("rwx------"));
    final var result = new Client(directory);
    try {
      for (var name : List.of("tls.crt", "tls.key", "ca.crt")) {
        final JsonNode encoded = secret.path("data").path(name);
        if (!encoded.isTextual() || encoded.asText().isBlank()) {
          throw new IllegalStateException("Incomplete authenticated Unified gRPC client identity");
        }
        final Path file = directory.resolve(name);
        Files.write(file, Base64.getDecoder().decode(encoded.asText()));
        Files.setPosixFilePermissions(file,
            PosixFilePermissions.fromString("rw-------"));
      }
      return result;
    } catch (Exception failure) {
      try {
        result.close();
      } catch (Exception cleanup) {
        failure.addSuppressed(cleanup);
      }
      throw failure;
    }
  }

  /** Private authenticated client material, deleted immediately after the public observation. */
  record Client(Path directory) implements AutoCloseable {
    Path certificate() {
      return directory.resolve("tls.crt");
    }

    Path privateKey() {
      return directory.resolve("tls.key");
    }

    Path trustCertificate() {
      return directory.resolve("ca.crt");
    }

    @Override
    public void close() throws Exception {
      for (var name : List.of("tls.crt", "tls.key", "ca.crt")) {
        Files.deleteIfExists(directory.resolve(name));
      }
      Files.delete(directory);
    }
  }

  private static ObjectNode secret(String name,
      Path directory, String identity, String peer) throws Exception {
    return KubernetesDocuments.data("Secret", name, Map.of(
        "tls.crt", Files.readString(directory.resolve(identity + ".crt")),
        "tls.key", Files.readString(directory.resolve(identity + ".key")),
        "ca.crt", Files.readString(directory.resolve(peer + ".crt"))));
  }

  private static void createIdentity(Path directory, String identity, String usage)
      throws Exception {
    final Path key = directory.resolve(identity + ".key");
    final Path certificate = directory.resolve(identity + ".crt");
    new BoundedCommand(directory, Map.of()).run(List.of(
        "openssl", "req", "-x509", "-newkey", "rsa:2048", "-noenc", "-days", "1",
        "-keyout", key.toString(), "-out", certificate.toString(),
        "-subj", "/CN=localhost",
        "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1",
        "-addext", "extendedKeyUsage=" + usage),
        "", Duration.ofSeconds(30)).checked();
    Files.setPosixFilePermissions(key,
        PosixFilePermissions.fromString("rw-------"));
  }
}
