package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.simplematch.marketreference.MatchingTopologyProfile;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;

/** Pins the Local verifier to the approved artifact and an isolated disposable cluster. */
class KubernetesSettingsProfileTest {
  @Test
  @ResourceLock(value = Resources.SYSTEM_PROPERTIES)
  void defaultsToApprovedArtifactsAndDisposableModeAcrossProfiles() {
    final String evidence = System.getProperty("kubernetesEvidence");
    final String mode = System.getProperty("kubernetesMode");
    final String day = System.getProperty("kubernetesTradingDay");
    final String profile = System.getProperty("kubernetesTopologyProfile");
    final String delivery = System.getProperty("kubernetesDeliveryManifest");
    try {
      System.setProperty("kubernetesEvidence", "out/verification/settings-contract-test");
      System.setProperty("kubernetesTradingDay", "2026-08-17");
      System.clearProperty("kubernetesMode");
      System.clearProperty("kubernetesTopologyProfile");
      System.clearProperty("kubernetesDeliveryManifest");
      final var actual = KubernetesSettings.selected();
      assertEquals(KindMode.DISPOSABLE, actual.mode());
      assertEquals(MatchingTopologyProfile.LOCAL_5_400, actual.topologyProfile());
      assertEquals(Path.of(System.getProperty("verificationRepoRoot"))
          .resolve("config/market-reference/approved/local/2026-08-17/delivery/manifest.yaml")
          .toAbsolutePath(), actual.delivery());

      System.setProperty("kubernetesTopologyProfile", "STANDARD_15_150");
      final var standard = KubernetesSettings.selected();
      assertEquals(KindMode.DISPOSABLE, standard.mode());
      assertEquals(Path.of(System.getProperty("verificationRepoRoot"))
          .resolve("tools/market-reference-builder/config/market-reference/approved/"
              + "2026-08-17/delivery/manifest.yaml").toAbsolutePath(), standard.delivery());

      System.setProperty("kubernetesMode", "dedicated");
      assertThrows(IllegalArgumentException.class, KubernetesSettings::selected,
          "Automated verification must not adopt the canonical shared cluster");
      System.setProperty("kubernetesMode", "disposable");
      assertEquals(KindMode.DISPOSABLE, KubernetesSettings.selected().mode());
    } finally {
      restore("kubernetesEvidence", evidence);
      restore("kubernetesMode", mode);
      restore("kubernetesTradingDay", day);
      restore("kubernetesTopologyProfile", profile);
      restore("kubernetesDeliveryManifest", delivery);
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
