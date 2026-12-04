package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Cleanup must confirm original nodes are gone before releasing the private kubeconfig. */
class KubernetesBusinessCleanupTest {
  @Test
  void observedRetainedNodesFailVerificationWithoutReleasingFiles() {
    final var sequence = new ArrayList<String>();
    assertThrows(
        IllegalStateException.class,
        () ->
            KubernetesBusinessEnvironment.deleteAndConfirmGone(
                () -> sequence.add("delete"),
                () -> {
                  sequence.add("observe");
                  return false;
                },
                () -> sequence.add("release")));
    assertEquals(List.of("delete", "observe"), sequence);
  }

  @Test
  void deleteAndObservationFailuresLeavePrivateCleanupAuthorityIntact() {
    final var sequence = new ArrayList<String>();
    final var failure = new IOException("docker unavailable");
    assertSame(
        failure,
        assertThrows(
            IOException.class,
            () ->
                KubernetesBusinessEnvironment.deleteAndConfirmGone(
                    () -> {
                      sequence.add("delete");
                      throw failure;
                    },
                    () -> {
                      sequence.add("observe");
                      return true;
                    },
                    () -> sequence.add("release"))));
    assertEquals(List.of("delete"), sequence);
    sequence.clear();
    assertSame(
        failure,
        assertThrows(
            IOException.class,
            () ->
                KubernetesBusinessEnvironment.deleteAndConfirmGone(
                    () -> sequence.add("delete"),
                    () -> {
                      sequence.add("observe");
                      throw failure;
                    },
                    () -> sequence.add("release"))));
    assertEquals(List.of("delete", "observe"), sequence);
  }

  @Test
  void releaseOccursOnlyAfterSuccessfulDeleteAndAbsenceCheck() {
    final var sequence = new ArrayList<String>();
    assertDoesNotThrow(() ->
        KubernetesBusinessEnvironment.deleteAndConfirmGone(
            () -> sequence.add("delete"),
            () -> {
              sequence.add("observe");
              return true;
            },
            () -> sequence.add("release")));
    assertEquals(List.of("delete", "observe", "release"), sequence);
  }
}
