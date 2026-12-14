package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class VerificationRunTest {
  @TempDir Path temporary;

  @Test
  void refusesExistingEvidenceWithoutStartingResources() throws Exception {
    final var resources = new ResourceFixture(temporary.resolve("external"));
    final Path existing = Files.createDirectory(temporary.resolve("existing"));
    final Path sentinel = Files.writeString(existing.resolve("foreign.txt"), "preserve");
    assertThrows(java.nio.file.FileAlreadyExistsException.class,
        () -> VerificationRun.verify(request(existing), resources,
            run -> {
              throw new AssertionError("scenario must not start");
            }));
    assertEquals("preserve", Files.readString(sentinel));
    assertEquals(0, resources.cleanupCount);
    assertEquals(null, resources.owned);
  }

  @Test
  void unavailableEvidenceNeverPreventsOwnedCleanup() throws Exception {
    final var resources = new ResourceFixture(temporary.resolve("root-replaced-external"));
    final Path foreign = Files.createDirectory(temporary.resolve("foreign-evidence-root"));
    final Path diagnostic = foreign.resolve("diagnostic.txt");
    Files.writeString(diagnostic, "foreign diagnostic");
    final var primary = new IOException("gate failed after evidence root replacement");
    final Path evidence = temporary.resolve("root-replaced");
    final var failure = assertThrows(IOException.class,
        () -> VerificationRun.verify(request(evidence), resources, run -> {
          Files.move(run.evidence(), run.evidence().resolveSibling("moved-original-evidence"));
          Files.createSymbolicLink(run.evidence(), foreign);
          throw primary;
        }));
    assertSame(primary, failure);
    assertEquals("foreign diagnostic", Files.readString(diagnostic));
    assertEquals(1, resources.cleanupCount,
        "Evidence availability must not control cleanup of independently owned resources");
    assertFalse(Files.exists(resources.owned));
  }

  @Test
  void partialSetupFailurePreservesThePrimaryErrorAndUnrelatedResources() throws Exception {
    final var resources = new ResourceFixture(temporary.resolve("external"));
    final IOException primary = new IOException("partial setup failure");
    resources.setupFailure = primary;
    final Path evidence = temporary.resolve("evidence");

    final Exception failure =
        assertThrows(
            IOException.class,
            () ->
                VerificationRun.verify(
                    request(evidence),
                    resources,
                    run -> {
                      throw new AssertionError("setup did not complete");
                    }));

    assertSame(primary, failure);
    assertEquals("foreign owner", Files.readString(resources.external.resolve("foreign")));
    assertFalse(Files.exists(resources.owned));
    assertEquals("owned resource", Files.readString(evidence.resolve("diagnostic.txt")));
  }

  @Test
  void reportsSuccessThroughAssertionsAndOwnedCleanupWithoutCustomVerdict() throws Exception {
    final var resources = new ResourceFixture(temporary.resolve("external"));
    final Path evidence = temporary.resolve("success");
    VerificationRun.verify(
        request(evidence),
        resources,
        run -> assertEquals("owned resource", Files.readString(resources.owned.resolve("state"))));

    assertFalse(Files.exists(evidence.resolve("summary.json")));
    assertFalse(Files.exists(evidence.resolve("diagnostic.txt")));
    assertFalse(Files.exists(resources.owned));
    assertEquals("foreign owner", Files.readString(resources.external.resolve("foreign")));
  }

  @Test
  void keepsTheBusinessFailureAndItsCleanupFailure() throws Exception {
    final var resources = new ResourceFixture(temporary.resolve("external"));
    final IOException primary =
        new IOException("business assertion failed password=primary-secret");
    final IOException cleanup = new IOException("owned cleanup failed password=cleanup-secret");
    resources.cleanupFailure = cleanup;
    final Path evidence = temporary.resolve("failed");
    final var failure =
        assertThrows(
            IOException.class,
            () ->
                VerificationRun.verify(
                    request(evidence),
                    resources,
                    run -> {
                      throw primary;
                    }));

    assertSame(primary, failure);
    assertArrayEquals(new Throwable[] {cleanup}, failure.getSuppressed());
    assertFalse(Files.exists(evidence.resolve("summary.json")));
    assertEquals("owned resource", Files.readString(evidence.resolve("diagnostic.txt")));
    assertTrue(Files.exists(resources.owned));
  }

  @Test
  void diagnosticFailureIsSuppressedOnPrimaryAndStillCleansTheOwnedResource() throws Exception {
    final var resources = new ResourceFixture(temporary.resolve("external"));
    final IOException primary = new IOException("scenario failure");
    resources.diagnosticFailure = new IOException("diagnostic collection unavailable");
    final Path evidence = temporary.resolve("missing-diagnostic-source");
    final IOException failure =
        assertThrows(
            IOException.class,
            () ->
                VerificationRun.verify(
                    request(evidence),
                    resources,
                    run -> {
                      throw primary;
                    }));
    assertSame(primary, failure);
    assertArrayEquals(new Throwable[] {resources.diagnosticFailure}, failure.getSuppressed());
    assertFalse(Files.exists(evidence.resolve("summary.json")));
    assertFalse(Files.exists(resources.owned));
  }

  @Test
  void diagnosticAssertionErrorCannotPreventOwnedCleanup() throws Exception {
    final var resources = new ResourceFixture(temporary.resolve("external"));
    final IOException primary = new IOException("business failed");
    final AssertionError diagnostic = new AssertionError("diagnostic probe failed");
    resources.diagnosticAssertion = diagnostic;
    final IOException observed =
        assertThrows(
            IOException.class,
            () ->
                VerificationRun.verify(
                    request(temporary.resolve("error-diagnostic")),
                    resources,
                    run -> {
                      throw primary;
                    }));
    assertSame(primary, observed);
    assertArrayEquals(new Throwable[] {diagnostic}, observed.getSuppressed());
    assertFalse(Files.exists(resources.owned));
  }

  @Test
  void cleanupFailureCannotTurnPassedAssertionsIntoSuccess() throws Exception {
    final var resources = new ResourceFixture(temporary.resolve("external"));
    resources.cleanupFailure = new IOException("owned cleanup failed");
    final Path evidence = temporary.resolve("cleanup-failed");
    final IOException cleanup =
        assertThrows(
            IOException.class,
            () ->
                VerificationRun.verify(
                    request(evidence),
                    resources,
                    run -> assertTrue(Files.exists(resources.owned))));
    assertSame(resources.cleanupFailure, cleanup);
    assertFalse(Files.exists(evidence.resolve("summary.json")));
  }

  @Test
  void everyRunCleansUpAndAllowsTheNextFreshRun() throws Exception {
    final var resources = new ResourceFixture(temporary.resolve("external"));
    final Path evidence = temporary.resolve("first-run");
    VerificationRun.verify(
        request(evidence), resources, run -> assertTrue(Files.exists(resources.owned)));

    assertFalse(Files.exists(evidence.resolve("summary.json")));
    assertFalse(Files.exists(resources.owned));
    assertFalse(Files.exists(evidence.resolve("diagnostic.txt")));
    final var next = new ResourceFixture(temporary.resolve("other-external"));
    VerificationRun.verify(
        request(temporary.resolve("second-run")),
        next,
        run -> assertTrue(Files.exists(next.owned)));
    assertFalse(Files.exists(next.owned));
  }

  @Test
  void timeoutPreservesItsIdentityAndStillCleansOwnedResources() throws Exception {
    final var resources = new ResourceFixture(temporary.resolve("external"));
    final TimeoutException timeout = new TimeoutException("scenario deadline");
    final var failure =
        assertThrows(
            TimeoutException.class,
            () ->
                VerificationRun.verify(
                    request(temporary.resolve("timeout")),
                    resources,
                    run -> {
                      throw timeout;
                    }));
    assertSame(timeout, failure);
    assertFalse(Files.exists(resources.owned));
  }

  @Test
  void recoverableCancellationAllowsCleanupAndRestoresTheInterruptFlag() throws Exception {
    final var resources = new ResourceFixture(temporary.resolve("external"));
    final var started = new CountDownLatch(1);
    final var failure = new AtomicReference<Exception>();
    final var interrupted = new AtomicBoolean();
    final Thread worker =
        new Thread(() -> {
          try {
            VerificationRun.verify(
                request(temporary.resolve("cancelled")),
                resources,
                run -> {
                  started.countDown();
                  Thread.sleep(30_000);
                });
          } catch (Exception cancelled) {
            failure.set(cancelled);
            interrupted.set(Thread.currentThread().isInterrupted());
          }
        });
    worker.start();
    try {
      assertTrue(started.await(5, TimeUnit.SECONDS));
      worker.interrupt();
      worker.join(5_000);
      assertFalse(worker.isAlive());
      assertTrue(failure.get() instanceof InterruptedException);
      assertTrue(interrupted.get());
      assertFalse(Files.exists(resources.owned));
    } finally {
      worker.interrupt();
      worker.join(5_000);
    }
  }

  private VerificationRequest request(Path evidence) {
    return new VerificationRequest(evidence);
  }

  private static final class ResourceFixture implements VerificationResources {
    private final Path external;
    private Path owned;
    private IOException setupFailure;
    private IOException cleanupFailure;
    private IOException diagnosticFailure;
    private AssertionError diagnosticAssertion;
    private int cleanupCount;

    ResourceFixture(Path external) throws IOException {
      this.external = Files.createDirectory(external);
      Files.writeString(external.resolve("foreign"), "foreign owner");
    }

    @Override
    public void preflight() {}

    @Override
    public void create(VerificationContext run) throws IOException {
      owned = Files.createDirectory(external.resolve(run.runId()));
      Files.writeString(owned.resolve("owner"), run.runId());
      Files.writeString(owned.resolve("state"), "owned resource");
      if (setupFailure != null) {
        throw setupFailure;
      }
    }

    @Override
    public void diagnose(VerificationContext run) throws IOException {
      if (diagnosticAssertion != null) {
        throw diagnosticAssertion;
      }
      if (diagnosticFailure != null) {
        throw diagnosticFailure;
      }
      Files.writeString(
          run.evidence().resolve("diagnostic.txt"), Files.readString(owned.resolve("state")));
    }

    @Override
    public void cleanup(VerificationContext run) throws IOException {
      cleanupCount++;
      if (Thread.currentThread().isInterrupted()) {
        throw new IOException("cleanup inherited an interrupted operation");
      }
      if (cleanupFailure != null) {
        throw cleanupFailure;
      }
      if (!run.runId().equals(Files.readString(owned.resolve("owner")))) {
        throw new IOException("resource ownership changed");
      }
      Files.delete(owned.resolve("state"));
      Files.delete(owned.resolve("owner"));
      Files.delete(owned);
    }
  }
}
