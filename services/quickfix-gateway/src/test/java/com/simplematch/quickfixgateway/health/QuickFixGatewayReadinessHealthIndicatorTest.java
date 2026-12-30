package com.simplematch.quickfixgateway.health;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.health.contributor.Status;

class QuickFixGatewayReadinessHealthIndicatorTest {
  @DisplayName("readiness stays out of service until startup recovery completes")
  @Test
  void readinessStaysOutOfServiceUntilStartupRecoveryCompletes() {
    final GatewayStartupState startupState = new GatewayStartupState();
    final GatewayReadinessHealthIndicator healthIndicator =
        new GatewayReadinessHealthIndicator(startupState, false, () -> false);

    assertThat(healthIndicator.health().getStatus()).isEqualTo(Status.OUT_OF_SERVICE);
    assertThat(healthIndicator.health().getDetails()).containsEntry("phase", "STARTING");
  }

  @DisplayName("readiness requires the QuickFIX acceptor when the acceptor is enabled")
  @Test
  void readinessRequiresQuickFixAcceptorWhenEnabled() {
    final GatewayStartupState startupState = new GatewayStartupState();
    startupState.markRecovering();
    startupState.markReady(0);
    final GatewayReadinessHealthIndicator healthIndicator =
        new GatewayReadinessHealthIndicator(startupState, true, () -> false);

    assertThat(healthIndicator.health().getStatus()).isEqualTo(Status.DOWN);
    assertThat(healthIndicator.health().getDetails()).containsEntry("acceptorRunning", false);
  }

  @DisplayName("readiness becomes up once recovery is complete and the acceptor is running")
  @Test
  void readinessBecomesUpWhenRecoveryIsCompleteAndAcceptorIsRunning() {
    final GatewayStartupState startupState = new GatewayStartupState();
    startupState.markRecovering();
    startupState.markReady(3);
    final GatewayReadinessHealthIndicator healthIndicator =
        new GatewayReadinessHealthIndicator(startupState, true, () -> true);

    assertThat(healthIndicator.health().getStatus()).isEqualTo(Status.UP);
    assertThat(healthIndicator.health().getDetails()).containsEntry("phase", "READY");
    assertThat(healthIndicator.health().getDetails()).containsEntry("replayedWalRecords", 3);
  }
}
