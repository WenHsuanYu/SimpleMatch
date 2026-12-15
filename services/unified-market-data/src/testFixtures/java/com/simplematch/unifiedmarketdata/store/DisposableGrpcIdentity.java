package com.simplematch.unifiedmarketdata.store;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;

/** Generates run-owned, short-lived TLS identities for real loopback transport tests. */
record DisposableGrpcIdentity(Path certificate, Path privateKey) {
  static DisposableGrpcIdentity create(Path directory, String name, String usage) throws Exception {
    final var certificate = directory.resolve(name + ".crt");
    final var privateKey = directory.resolve(name + ".key");
    final var command = List.of("openssl", "req", "-x509", "-newkey", "rsa:2048",
        "-noenc", "-days", "1", "-keyout", privateKey.toString(),
        "-out", certificate.toString(), "-subj", "/CN=localhost",
        "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1",
        "-addext", "extendedKeyUsage=" + usage);
    final var process = new ProcessBuilder(command)
        .redirectOutput(ProcessBuilder.Redirect.DISCARD)
        .redirectError(ProcessBuilder.Redirect.DISCARD).start();
    try {
      if (!process.waitFor(15, TimeUnit.SECONDS) || process.exitValue() != 0) {
        throw new IllegalStateException("Unable to provision disposable TLS test identity");
      }
    } finally {
      if (process.isAlive()) {
        process.destroyForcibly();
      }
    }
    return new DisposableGrpcIdentity(certificate, privateKey);
  }
}
