package com.simplematch.tools.kubernetes;

import com.simplematch.marketreference.MatchingTopologyProfile;

/** The verified approval, rather than Kafka's observed metadata, owns expected topic topology. */
final class KubernetesExpectedTopology {
  private KubernetesExpectedTopology() {}

  static MatchingTopologyProfile from(KubernetesBusinessEnvironment.PublicOrder context) {
    final var selected = context.settings().topologyProfile();
    selected.requireRoutingPolicy(context.input().artifact().artifact().routingPolicy());
    return selected;
  }
}
