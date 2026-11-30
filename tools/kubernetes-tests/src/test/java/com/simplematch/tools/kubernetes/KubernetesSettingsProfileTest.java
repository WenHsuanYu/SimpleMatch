package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;

/** Preserves safe mode selection for Local Kubernetes verification. */
class KubernetesSettingsProfileTest {
  @Test
  @ResourceLock(value = Resources.SYSTEM_PROPERTIES)
  void defaultsToDisposableAndRequiresExplicitDedicatedSelection() {
    final String evidence = System.getProperty("kubernetesEvidence");
    final String mode = System.getProperty("kubernetesMode");
    try {
      System.setProperty("kubernetesEvidence", "out/verification/settings-contract-test");
      System.clearProperty("kubernetesMode");
      assertEquals(KindMode.DISPOSABLE, KubernetesSettings.selected().mode());
      System.setProperty("kubernetesMode", "dedicated");
      assertEquals(KindMode.DEDICATED, KubernetesSettings.selected().mode());
      System.setProperty("kubernetesMode", "disposable");
      assertEquals(KindMode.DISPOSABLE, KubernetesSettings.selected().mode());
    } finally {
      restore("kubernetesEvidence", evidence);
      restore("kubernetesMode", mode);
    }
  }

  private static void restore(String name, String value) {
    if (value == null) {
      System.clearProperty(name);
    } else {
      System.setProperty(name, value);
    }
  }
}
