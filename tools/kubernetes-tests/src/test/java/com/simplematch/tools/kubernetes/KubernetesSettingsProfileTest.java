package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.simplematch.marketreference.MatchingTopologyProfile;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;

/** Pins the Local verifier to the approved artifact and topology. */
class KubernetesSettingsProfileTest {
  @Test
  @ResourceLock(value = Resources.SYSTEM_PROPERTIES)
  void defaultsToApprovedLocalArtifactAndTopology() {
    final String evidence = System.getProperty("kubernetesEvidence");
    final String day = System.getProperty("kubernetesTradingDay");
    final String profile = System.getProperty("kubernetesTopologyProfile");
    final String delivery = System.getProperty("kubernetesDeliveryManifest");
    try {
      System.setProperty("kubernetesEvidence", "out/verification/settings-contract-test");
      System.setProperty("kubernetesTradingDay", "2026-08-17");
      System.clearProperty("kubernetesTopologyProfile");
      System.clearProperty("kubernetesDeliveryManifest");
      final var actual = KubernetesSettings.selected();
      assertEquals(MatchingTopologyProfile.LOCAL_5_400, actual.topologyProfile());
      assertEquals(Path.of(System.getProperty("verificationRepoRoot"))
          .resolve("config/market-reference/approved/local/2026-08-17/market_reference.json")
          .toAbsolutePath(), actual.delivery());

      System.setProperty("kubernetesTopologyProfile", "STANDARD_15_150");
      assertThrows(IllegalArgumentException.class, KubernetesSettings::selected);
    } finally {
      restore("kubernetesEvidence", evidence);
      restore("kubernetesTradingDay", day);
      restore("kubernetesTopologyProfile", profile);
      restore("kubernetesDeliveryManifest", delivery);
    }
  }

  @Test
  @ResourceLock(value = Resources.SYSTEM_PROPERTIES)
  void rejectsTelemetryOutsideTheCompleteBackendScenario() {
    final String evidence = System.getProperty("kubernetesEvidence");
    final String scenario = System.getProperty("kubernetesScenario");
    final String telemetry = System.getProperty("kubernetesTelemetry");
    try {
      System.setProperty("kubernetesEvidence", "out/verification/settings-contract-test");
      System.setProperty("kubernetesScenario", "risk-command");
      System.setProperty("kubernetesTelemetry", "true");
      assertThrows(IllegalArgumentException.class, KubernetesSettings::selected);
      System.setProperty("kubernetesScenario", "resting-buy");
      System.setProperty("kubernetesTelemetry", "invalid");
      assertThrows(IllegalArgumentException.class, KubernetesSettings::selected);
      System.clearProperty("kubernetesTelemetry");
      assertFalse(KubernetesSettings.selected().telemetry());
      System.setProperty("kubernetesTelemetry", "false");
      assertFalse(KubernetesSettings.selected().telemetry());
      System.setProperty("kubernetesTelemetry", "true");
      assertTrue(KubernetesSettings.selected().telemetry());
    } finally {
      restore("kubernetesEvidence", evidence);
      restore("kubernetesScenario", scenario);
      restore("kubernetesTelemetry", telemetry);
    }
  }

  private static void restore(String key, String value) {
    if (value == null) {
      System.clearProperty(key);
    } else {
      System.setProperty(key, value);
    }
  }
}
