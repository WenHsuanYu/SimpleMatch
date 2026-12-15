package com.simplematch.tools.kubernetes;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.time.Duration;
import java.util.UUID;

/** Owns setup, Jupiter assertions, failure diagnostics and exact cleanup for one live run. */
public final class VerificationRun {
  private VerificationRun() {}

  /** Executes a new scenario while preserving primary and cleanup failures. */
  public static void verify(VerificationRequest request, VerificationResources resources,
      Scenario scenario) throws Exception {
    resources.preflight();
    final var evidence = request.evidence().toAbsolutePath().normalize();
    Files.createDirectories(evidence.getParent());
    Files.createDirectory(evidence);
    final var context = new VerificationContext(UUID.randomUUID().toString(), evidence);
    try (var scope = new Scope(context, resources)) {
      try {
        resources.create(scope.context);
        final long verificationStarted = System.nanoTime();
        scenario.verify(scope.context);
        System.getLogger(VerificationRun.class.getName()).log(
            System.Logger.Level.INFO, "Business verification: {0} ms",
            Duration.ofNanos(System.nanoTime() - verificationStarted).toMillis());
      } catch (Exception | AssertionError failure) {
        scope.primaryFailure = failure;
        if (failure instanceof InterruptedException) {
          Thread.currentThread().interrupt();
        }
        throw failure;
      }
    }
  }

  /** Represents the actual service assertions executed by a Jupiter test. */
  @FunctionalInterface
  public interface Scenario {
    /** Performs the selected assertion against the prepared live resources. */
    void verify(VerificationContext run) throws Exception;
  }

  private static final class Scope implements AutoCloseable {
    private final VerificationResources resources;
    private final VerificationContext context;
    private boolean cleanupInterrupted;
    private Throwable primaryFailure;

    private Scope(
        VerificationContext context, VerificationResources resources) {
      this.resources = resources;
      this.context = context;
    }

    @Override
    public void close() throws Exception {
      final boolean interrupted = Thread.interrupted();
      try {
        finish();
      } finally {
        if (interrupted || cleanupInterrupted) {
          Thread.currentThread().interrupt();
        }
      }
    }

    private void finish() throws Exception {
      Throwable failure = null;
      if (primaryFailure != null) {
        try {
          if (!Files.isDirectory(context.evidence(), LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("Verification diagnostic destination is unavailable");
          }
          resources.diagnose(context);
        } catch (Exception | AssertionError diagnosticError) {
          cleanupInterrupted |= Thread.interrupted()
              || diagnosticError instanceof InterruptedException;
          if (!diagnosticError.equals(primaryFailure)) {
            primaryFailure.addSuppressed(diagnosticError);
          }
        }
      }
      try {
        final long cleanupStarted = System.nanoTime();
        resources.cleanup(context);
        System.getLogger(VerificationRun.class.getName()).log(
            System.Logger.Level.INFO, "Cleanup: {0} ms",
            Duration.ofNanos(System.nanoTime() - cleanupStarted).toMillis());
      } catch (Exception | AssertionError cleanupError) {
        failure = recordFailure(failure, cleanupError);
      }
      if (failure instanceof Exception checked) {
        throw checked;
      }
      if (failure instanceof Error unchecked) {
        throw unchecked;
      }
    }

    private Throwable recordFailure(Throwable primary, Throwable secondary) {
      final boolean signalled = Thread.interrupted();
      cleanupInterrupted =
          cleanupInterrupted || signalled || secondary instanceof InterruptedException;
      if (primary == null) {
        return secondary;
      }
      primary.addSuppressed(secondary);
      return primary;
    }
  }
}
