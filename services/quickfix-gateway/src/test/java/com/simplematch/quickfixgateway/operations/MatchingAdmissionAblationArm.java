package com.simplematch.quickfixgateway.operations;

import java.time.Duration;
import java.util.Optional;

/** Shared experimental policy inputs; not approved deployment calibration. */
enum MatchingAdmissionAblationArm {
  A0, A1, A2, A3;

  Optional<GatewayBacklogPolicy> policy() {
    return switch (this) {
      case A0, A1 -> Optional.empty();
      // The 2s/4s windows are provisional values from the RF1 component trace.
      case A2, A3 -> Optional.of(new GatewayBacklogPolicy(
          Duration.ofSeconds(2), Duration.ofSeconds(4), this == A3
              // Synthetic boundaries test the additional guard, not Local thresholds.
              ? Optional.of(new GatewayBacklogPolicy.NativePressureLimits(8, 16, 8, 16))
              : Optional.empty()));
    };
  }
}
