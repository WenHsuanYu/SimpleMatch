package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Validates captured runtime identity without introducing persistent ownership receipts. */
class KubernetesOwnershipTest {
  private static final String RUN = "12345678-1234-1234-1234-123456789012";
  @TempDir Path temporary;

  @Test
  void currentDisposableIdentityIsTypedAndNotWrittenToDisk() {
    final var owner = ownership(KindMode.namespace(RUN), KindMode.namespace(RUN), true);
    assertEquals(RUN, owner.runId());
    assertEquals("desktop-linux", owner.docker().context().name());
    assertEquals(KindMode.namespace(RUN), owner.namespace());
    assertEquals(nodes(), owner.cluster().nodeIds());
  }

  @Test
  void refusesForeignClusterNamespaceAndUnprovenCreation() {
    assertThrows(IllegalArgumentException.class,
        () -> ownership(KindMode.namespace(RUN), "simplematch-live", true));
    assertThrows(IllegalArgumentException.class,
        () -> ownership("unrelated-namespace", KindMode.namespace(RUN), true));
    assertThrows(IllegalArgumentException.class,
        () -> ownership(KindMode.namespace(RUN), KindMode.namespace(RUN), false));
  }

  @Test
  void requiresCompleteUniqueNodeIdentitiesBeforeRunOwnershipExists() {
    assertThrows(IllegalArgumentException.class,
        () -> new KubernetesOwnership.Cluster(KindMode.namespace(RUN), "", true, true,
            nodes(), List.of()));
    assertThrows(IllegalArgumentException.class,
        () -> new KubernetesOwnership.Cluster(KindMode.namespace(RUN), "cluster-uid", true, true,
            nodes().subList(0, 3), List.of()));
    assertThrows(IllegalArgumentException.class,
        () -> new KubernetesOwnership.Cluster(KindMode.namespace(RUN), "cluster-uid", true, true,
            List.of(nodes().getFirst(), nodes().getFirst(), nodes().get(2), nodes().get(3)),
            List.of()));
  }

  private KubernetesOwnership ownership(String namespace, String cluster, boolean created) {
    return new KubernetesOwnership(RUN,
        new DockerIdentity(new DockerContext("desktop-linux"), "daemon"),
        new KubernetesOwnership.Cluster(cluster, "cluster-uid", created, true, nodes(), List.of()),
        namespace, "namespace-uid", KindMode.DISPOSABLE,
        temporary.resolve("kubeconfig").toAbsolutePath());
  }

  private static List<String> nodes() {
    return List.of("a", "b", "c", "d").stream().map(value -> value.repeat(64)).toList();
  }
}
