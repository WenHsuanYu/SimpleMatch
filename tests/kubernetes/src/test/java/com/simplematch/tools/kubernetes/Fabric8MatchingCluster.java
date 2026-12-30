package com.simplematch.tools.kubernetes;

import com.simplematch.tools.kubernetes.MatchingRecoveryVerifier.FaultMode;
import com.simplematch.tools.kubernetes.MatchingRecoveryVerifier.MatchingCluster;
import com.simplematch.tools.kubernetes.MatchingRecoveryVerifier.PodIdentity;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.readiness.Readiness;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

final class Fabric8MatchingCluster implements MatchingCluster {

  private final KubernetesClient k8s;
  private final String namespace;
  private final OffsetReader offsetReader;

  @FunctionalInterface
  interface OffsetReader {
    long committedNext(int partition, Duration budget) throws Exception;
  }

  Fabric8MatchingCluster(KubernetesClient k8s, String namespace, OffsetReader offsetReader) {
    this.k8s = Objects.requireNonNull(k8s, "k8s");
    this.namespace = Objects.requireNonNull(namespace, "namespace");
    this.offsetReader = Objects.requireNonNull(offsetReader, "offsetReader");
  }

  @Override
  public PodIdentity currentOwner(int partition) {
    final String name = "matching-" + partition;
    final Pod pod = k8s.pods().inNamespace(namespace).withName(name).get();
    if (pod == null || pod.getMetadata() == null || pod.getMetadata().getUid() == null) {
      throw new IllegalStateException("Matching Pod not found: " + name);
    }
    return new PodIdentity(name, pod.getMetadata().getUid());
  }

  @Override
  public PodIdentity replaceAndAwaitReady(PodIdentity previous, FaultMode mode, Duration budget) {
    final var podResource = k8s.pods().inNamespace(namespace).withName(previous.name());

    // Exhaustive switch：明確區分優雅刪除與強制立即驅逐
    switch (mode) {
      case FaultMode.PodReplacement() -> podResource.delete();
      case FaultMode.ImmediatePodEviction() -> podResource.withGracePeriod(0).delete();
    }

    // 原生 K8s Watch API：單一連線事件驅動，無需 500ms fork kubectl 輪詢
    final Pod replacement = podResource.waitUntilCondition(
        pod -> pod != null
            && pod.getMetadata() != null
            && !previous.uid().equals(pod.getMetadata().getUid())
            && Readiness.isPodReady(pod),
        budget.toMillis(),
        TimeUnit.MILLISECONDS);

    return new PodIdentity(previous.name(), replacement.getMetadata().getUid());
  }

  @Override
  public long committedNextOffset(int partition, Duration budget) throws Exception {
    return offsetReader.committedNext(partition, budget);
  }
}
