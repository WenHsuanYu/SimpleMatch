package com.simplematch.unifiedmarketdata.store;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.PrintStream;
import java.io.Reader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import org.postgresql.ds.PGSimpleDataSource;

/** One explicitly confirmed, offline-only Local rebuild using the restricted migrator. */
final class UnifiedOfflineRebuild {
  private static final long MAXIMUM_CAPTURE_BYTES = 64L * 1024 * 1024;
  private static final Duration TRANSACTION_TIMEOUT = Duration.ofMinutes(2);

  private UnifiedOfflineRebuild() {}

  /** Never starts, stops, or reconfigures a deployment; those proofs belong to the caller. */
  static void execute(Map<String, String> environment, Reader confirmation, PrintStream output)
      throws Exception {
    Objects.requireNonNull(confirmation, "operator confirmation");
    Objects.requireNonNull(output, "operator output");
    final var source = UnifiedMarketDataApplication.Config.sourceFrom(environment);
    final var migrator = UnifiedMarketDataApplication.openPhysicalDatabase(
        UnifiedMarketDataApplication.Config.required(environment, "SIMPLEMATCH_POSTGRES_DSN"));
    final var target = selectedTarget(environment, source);
    UnifiedGenerationRebuild.inspect(migrator, target, source.proofTimeout());
    confirmTarget(target, confirmation, output);
    reportResult(output, captureAndCommit(migrator, source, target));
  }

  private static UnifiedGenerationRebuild.Target selectedTarget(Map<String, String> environment,
      UnifiedMarketDataRuntime.Source source) {
    final var target = new UnifiedGenerationRebuild.Target(
        UUID.fromString(UnifiedMarketDataApplication.Config.required(environment,
            "SIMPLEMATCH_BOOTSTRAP_RUN_ID")),
        UnifiedMarketDataApplication.Config.required(environment, "SIMPLEMATCH_BOOTSTRAP_DATABASE"),
        UnifiedMarketDataApplication.Config.required(environment,
            "SIMPLEMATCH_BOOTSTRAP_SYSTEM_IDENTIFIER"),
        source.generation(), source.matchingImage());
    return target;
  }

  private static void confirmTarget(UnifiedGenerationRebuild.Target target, Reader confirmation,
      PrintStream output) throws IOException {
    final var expected = "rebuild " + target.database() + " " + target.systemIdentifier()
        + " " + target.generation().id();
    output.printf("Local PostgreSQL: %s (system %s)%n", target.database(),
        target.systemIdentifier());
    output.printf("Current UMD generation: %s%n", target.generation().id());
    output.println("Only continue after the old process and streams are terminated, "
        + "its controller is held at zero, and external restarts are excluded.");
    output.printf("Type exactly '%s' to confirm: %n", expected);
    if (output.checkError()) {
      throw new IllegalStateException("Unified operator output unavailable before confirmation");
    }
    if (!expected.equals(new BufferedReader(confirmation).readLine())) {
      throw new IllegalStateException("Unified rebuild confirmation did not match Local target");
    }
  }

  private static UnifiedGenerationRebuild.Evidence captureAndCommit(
      PGSimpleDataSource migrator, UnifiedMarketDataRuntime.Source source,
      UnifiedGenerationRebuild.Target target) throws Exception {
    // Private, run-owned temporary disk; neither captured bytes nor credentials are printed.
    final Path directory = Files.createTempDirectory("unified-offline-rebuild-",
        PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
    final UnifiedGenerationRebuild.Evidence evidence;
    try {
      evidence = UnifiedGenerationRebuild.rebuildConfirmed(migrator, source.bootstrap(),
          source.proofTimeout(), directory, MAXIMUM_CAPTURE_BYTES, TRANSACTION_TIMEOUT, target);
      Files.delete(directory);
    } catch (Exception | Error failure) {
      try {
        Files.deleteIfExists(directory);
      } catch (IOException cleanup) {
        failure.addSuppressed(cleanup);
      }
      throw failure;
    }
    return evidence;
  }

  private static void reportResult(PrintStream output, UnifiedGenerationRebuild.Evidence evidence) {
    // Only report success after PostgreSQL commit and all owned cleanup succeeds.
    output.printf("records=%d bytes=%d proof_ms=%d replay_ms=%d%n",
        evidence.records(), evidence.bytes(), evidence.proofElapsed().toMillis(),
        evidence.replayElapsed().toMillis());
    output.printf("new_generation=%s%n", evidence.generation().id());
    output.println("Rebuild committed. Remain stopped until the Local controller publishes "
        + "the new generation and verifies restart/reconnect.");
    if (output.checkError()) {
      throw new IllegalStateException(
          "Unified operator output failed after commit; inspect durable generation before retry");
    }
  }
}
