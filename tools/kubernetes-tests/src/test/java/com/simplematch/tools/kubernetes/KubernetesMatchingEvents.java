package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import com.simplematch.marketreference.MatchingTopologyProfile;
import java.nio.file.Path;
import java.util.Objects;

/** Reuses the existing Kafka observer and exact-byte redelivery implementation inside kind. */
final class KubernetesMatchingEvents extends KubernetesMatchingEventQueries
    implements AutoCloseable {
  private static final String POD = "critical-consumer-kafka-observer";
  private final KubernetesObserverPodLifecycle lifecycle;
  private final KubernetesMatchingObserverTransport transport;

  KubernetesMatchingEvents(KubernetesBusinessEnvironment.PublicOrder context) throws Exception {
    this(context, POD);
  }

  /** Starts a new bounded observer for one selected verification phase. */
  KubernetesMatchingEvents(KubernetesBusinessEnvironment.PublicOrder context, String podName)
      throws Exception {
    final var target = context.target();
    final var manifest = observerPod(context.settings().root(),
        KubernetesExpectedTopology.from(context), podName);
    lifecycle = new KubernetesObserverPodLifecycle(target, manifest);
    transport = new KubernetesMatchingObserverTransport(target, lifecycle,
        KubernetesExpectedTopology.from(context));
  }

  static JsonNode observerPod(Path root, MatchingTopologyProfile profile) throws Exception {
    return observerPod(root, profile, POD);
  }

  static JsonNode observerPod(Path root, MatchingTopologyProfile profile, String podName)
      throws Exception {
    final var manifest = new ObjectMapper(new YAMLFactory()).readTree(root
        .resolve("deploy/k8s/verification/critical-consumer-kafka-observer-pod.yaml").toFile());
    ((ObjectNode) manifest.path("metadata")).put("name", podName);
    final var command = (ArrayNode) manifest.at("/spec/containers/0/command");
    command.add("--topology-profile")
        .add(Objects.requireNonNull(profile, "profile is required").name());
    return manifest;
  }

  /** Deletes only the observed Pod generation after its final observation completes. */
  @Override
  public void close() throws Exception {
    lifecycle.close();
  }

  JsonNode observe(JsonNode command, JsonNode delivery, String phase) throws Exception {
    assertEquals(command.required("routingPartition").asInt(),
        delivery.required("sourcePartition").asInt());
    final var observed = observeAccepted(command,
        delivery.required("sourceOffset").asLong(), phase);
    assertEquals(delivery.required("eventId"), observed.required("eventId"));
    assertEquals(delivery.required("sourceOffset").asLong(), observed.required("offset").asLong());
    return observed;
  }

  JsonNode redeliver(JsonNode command, JsonNode delivery) throws Exception {
    transport.invoke("MatchingEventRedeliveryMain", command,
        delivery.required("sourceOffset").asLong(),
        "redelivery");
    final var observed = transport.result("redelivery", "redelivery.json");
    assertEquals(delivery.required("eventId"), observed.required("eventId"));
    return observed;
  }

  JsonNode observeAccepted(JsonNode command, long offset, String phase) throws Exception {
    transport.invoke("MatchingEventObservationMain", command, offset, phase);
    return transport.result(phase, "matching-event-observation.json");
  }

  /** Verifies the Kafka command's physical key before observing its Matching Event. */
  JsonNode observeAccepted(JsonNode command, long offset, String phase,
      JsonNode originalCommandEnds) throws Exception {
    transport.invoke("MatchingEventObservationMain", command, offset, phase,
        originalCommandEnds);
    return transport.result(phase, "matching-event-observation.json");
  }

  /** Reads the independent physical command proof from the same observer invocation. */
  JsonNode commandObservation(String phase) throws Exception {
    return transport.result(phase, "matching-command-observation.json");
  }

  @Override
  KubernetesMatchingObserverTransport transport() {
    return transport;
  }
}
