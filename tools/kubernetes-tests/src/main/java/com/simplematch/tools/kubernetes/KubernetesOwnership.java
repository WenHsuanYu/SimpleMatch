package com.simplematch.tools.kubernetes;

import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.UUID;

/** Captured in-process identity of the disposable cluster; never a persisted cleanup authority. */
record KubernetesOwnership(String runId, DockerIdentity docker, Cluster cluster,
    String namespace, String namespaceUid, KindMode mode, Path kubeconfig) {

  KubernetesOwnership {
    if (!UUID.fromString(runId).toString().equals(runId)
        || mode != KindMode.DISPOSABLE
        || !namespace.equals(KindMode.namespace(runId))
        || !cluster.name().equals(mode.cluster(runId))
        || !cluster.created() || !cluster.prepared()
        || !kubeconfig.isAbsolute() || !kubeconfig.endsWith("kubeconfig")) {
      throw new IllegalArgumentException("Only the current prepared disposable run is owned");
    }
  }

  record Cluster(String name, String uid, boolean created, boolean prepared,
      List<String> nodeIds, List<String> volumes) {
    Cluster {
      nodeIds = List.copyOf(nodeIds);
      volumes = List.copyOf(volumes);
      if (new HashSet<>(nodeIds).size() != nodeIds.size()) {
        throw new IllegalArgumentException("cluster node identities must be unique");
      }
      if (prepared && (uid.isBlank() || nodeIds.size() != 4)) {
        throw new IllegalArgumentException("prepared cluster requires UID and four node IDs");
      }
    }
  }
}
