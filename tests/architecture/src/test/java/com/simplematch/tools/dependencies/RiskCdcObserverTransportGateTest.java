package com.simplematch.tools.dependencies;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/** Tests failure cleanup at the Risk CDC physical-callback gate boundary. */
final class RiskCdcObserverTransportGateTest {
  @Test
  void earlyAssertionReleasesBlockedCallbackWithoutReplacingPrimaryFailure() throws Exception {
    final var gate = new RiskCdcObserverTransport.Gate(UUID.randomUUID(), false);
    final var primary = new AssertionError("Injected verification failure before ACK");
    try (var callback = Executors.newSingleThreadExecutor()) {
      final var waiting = callback.submit(gate::awaitRelease);
      try {
        final var failure = assertThrows(AssertionError.class,
            () -> RiskCdcObserverTransport.withGateRelease(gate, () -> {
              throw primary;
            }));
        assertSame(primary, failure);
        waiting.get(1, TimeUnit.SECONDS);
      } finally {
        gate.release();
      }
    }
  }

  @Test
  void checkedFailureReleasesBlockedCallbackWithoutReplacingPrimaryFailure() throws Exception {
    final var gate = new RiskCdcObserverTransport.Gate(UUID.randomUUID(), false);
    final var primary = new IOException("Injected source observation failure");
    try (var callback = Executors.newSingleThreadExecutor()) {
      final var waiting = callback.submit(gate::awaitRelease);
      try {
        final var failure = assertThrows(IOException.class,
            () -> RiskCdcObserverTransport.withGateRelease(gate, () -> {
              throw primary;
            }));
        assertSame(primary, failure);
        waiting.get(1, TimeUnit.SECONDS);
      } finally {
        gate.release();
      }
    }
  }
}
