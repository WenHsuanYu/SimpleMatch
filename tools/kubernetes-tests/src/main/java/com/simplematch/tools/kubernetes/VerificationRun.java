package com.simplematch.tools.kubernetes;

/** Owns setup, Jupiter assertions, failure diagnostics and exact cleanup for one live run. */
public final class VerificationRun {
  private VerificationRun() {}

  /** Executes a new scenario while preserving primary and cleanup failures. */
  public static void verify(VerificationRequest request, VerificationResources resources,
      Scenario scenario) throws Exception {
    final var workspace = VerificationWorkspace.open(
        request.evidence(), request.coordination(), resources.preflight());
    try (var scope = new Scope(workspace, resources)) {
      try {
        workspace.requireEvidenceIdentity();
        resources.create(scope.context);
        scenario.verify(scope.context);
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
    private final VerificationWorkspace workspace;
    private final VerificationResources resources;
    private final VerificationContext context;
    private boolean cleanupInterrupted;
    private Throwable primaryFailure;

    private Scope(
        VerificationWorkspace workspace, VerificationResources resources) {
      this.workspace = workspace;
      this.resources = resources;
      this.context = new VerificationContext(workspace.runId(), workspace.evidence());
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
          workspace.requireEvidenceIdentity();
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
        workspace.requireEvidenceIdentity();
        resources.cleanup(context);
      } catch (Exception | AssertionError cleanupError) {
        failure = recordFailure(failure, cleanupError);
      }
      try {
        workspace.close();
      } catch (Exception leaseFailure) {
        failure = recordFailure(failure, leaseFailure);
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
