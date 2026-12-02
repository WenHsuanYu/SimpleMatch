package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Owns one bounded Kafka observer Pod and verifies its original Kubernetes identity. */
final class KubernetesObserverPodLifecycle implements AutoCloseable {
  private final ObjectMapper json = new ObjectMapper();
  private final PodOperations operations;
  private final PodIdentity identity;

  /** Identifies one run-owned Pod generation. */
  record PodIdentity(String name, String namespace, String runId, String uid) {
    PodIdentity {
      for (String value : List.of(name, namespace, runId, uid)) {
        if (value.isBlank()) {
          throw new IllegalArgumentException("observer Pod identity must not be blank");
        }
      }
    }
  }

  KubernetesObserverPodLifecycle(KubernetesScenarioTarget target, JsonNode manifest)
      throws Exception {
    operations = new PodOperations(target, json);
    final String name = manifest.at("/metadata/name").asText();
    final var document = KubernetesDocuments.relocate(
        manifest, target.namespace(), target.run().runId(), target.replacements());
    final var created = json.readTree(target.client().run(json.writeValueAsString(document),
        "create", "-f", "-", "-o", "json"));
    final PodIdentity createdIdentity = createdIdentity(
        created, name, target.namespace(), target.run().runId());
    try {
      operations.awaitReady(createdIdentity);
      Files.writeString(target.run().evidence().resolve("observer-" + name + ".json"),
          json.writeValueAsString(Map.of("name", createdIdentity.name(),
              "uid", createdIdentity.uid(), "runId", createdIdentity.runId(),
              "activeDeadlineSeconds", manifest.at("/spec/activeDeadlineSeconds").asLong())));
    } catch (Exception | Error failure) {
      try {
        operations.deleteOriginal(createdIdentity);
      } catch (Exception | Error cleanup) {
        failure.addSuppressed(cleanup);
      }
      throw failure;
    }
    identity = createdIdentity;
  }

  String name() {
    return identity.name();
  }

  /** Captures only the exact Pod UID returned by the successful create request. */
  static PodIdentity createdIdentity(JsonNode created, String name, String namespace,
      String runId) {
    if (created == null || !"Pod".equals(created.path("kind").asText())) {
      throw new IllegalStateException("The observer create response must identify a Pod");
    }
    final PodIdentity result = new PodIdentity(name, namespace, runId,
        created.at("/metadata/uid").asText());
    requireIdentity(created, result);
    return result;
  }

  /** Uses UID and resourceVersion preconditions to prevent deleting a replacement Pod. */
  static JsonNode deletionOptions(JsonNode current, PodIdentity identity) {
    requireIdentity(current, identity);
    final String resourceVersion = current.at("/metadata/resourceVersion").asText();
    if (resourceVersion.isBlank()) {
      throw new IllegalStateException("observer Pod resourceVersion is missing");
    }
    return new ObjectMapper().valueToTree(Map.of("apiVersion", "v1", "kind", "DeleteOptions",
        "propagationPolicy", "Foreground", "preconditions",
        Map.of("uid", identity.uid(), "resourceVersion", resourceVersion)));
  }

  /** Checks Pod identity, readiness, and remaining time before a bounded Kafka operation. */
  static void requireReadyPod(JsonNode current, PodIdentity identity, Instant now,
      Duration requiredTime) {
    requireIdentity(current, identity);
    if (!PodOperations.ready(current)) {
      throw new IllegalStateException(
          "The Kafka observer Pod requires phase Running and condition Ready=True");
    }
    PodOperations.requireLifetime(current, now, requiredTime);
  }

  private static void requireIdentity(JsonNode current, PodIdentity identity) {
    if (!identity.name().equals(current.at("/metadata/name").asText())
        || !identity.namespace().equals(current.at("/metadata/namespace").asText())
        || !identity.runId().equals(current.at("/metadata/labels/"
            + OwnedNamespace.OWNER_LABEL.replace("/", "~1")).asText())
        || !identity.uid().equals(current.at("/metadata/uid").asText())) {
      throw new IllegalStateException(
          "The observed Kafka Pod metadata does not match the original Pod identity");
    }
  }

  void requireAvailable(Duration minimumRemaining) throws Exception {
    operations.requireAvailable(identity, minimumRemaining);
  }

  /** Deletes this run's original Pod generation. */
  @Override
  public void close() throws Exception {
    operations.deleteOriginal(identity);
  }

  static boolean transientGetFailure(IOException failure) {
    final String message = Objects.toString(failure.getMessage(), "").toLowerCase(Locale.ROOT);
    return message.contains("(toomanyrequests)")
        || message.contains("(internalerror)")
        || message.contains("(serviceunavailable)")
        || message.contains("(servertimeout)")
        || message.contains("(gatewaytimeout)")
        || message.contains("(badgateway)")
        || message.matches("(?s).*\\b(?:http|status|code)[ :=]+(?:429|500|502|503|504)\\b.*")
        || message.contains("connection refused")
        || message.contains("i/o timeout")
        || message.contains("context deadline exceeded")
        || message.contains("server is currently unable to handle the request");
  }

  static boolean resourceVersionConflict(IOException failure) {
    final String message = Objects.toString(failure.getMessage(), "").toLowerCase(Locale.ROOT);
    return message.contains("(conflict)")
        || message.contains("the object has been modified")
        || message.contains("409 conflict");
  }

  /** Owns bounded Pod observation and UID-fenced removal, including constructor-failure cleanup. */
  private static final class PodOperations {
    private final KubernetesScenarioTarget target;
    private final ObjectMapper json;

    private PodOperations(KubernetesScenarioTarget target, ObjectMapper json) {
      this.target = target;
      this.json = json;
    }

    private static boolean ready(JsonNode current) {
      return "Running".equals(current.at("/status/phase").asText())
          && java.util.stream.StreamSupport.stream(
              current.at("/status/conditions").spliterator(), false)
              .anyMatch(condition -> "Ready".equals(condition.path("type").asText())
                  && "True".equals(condition.path("status").asText()));
    }

    private static void requireLifetime(JsonNode current, Instant now, Duration requiredTime) {
      final long lifetime = current.at("/spec/activeDeadlineSeconds").asLong(-1);
      final String start = current.at("/status/startTime").asText();
      if (lifetime <= 0 || start.isBlank() || requiredTime.isNegative()
          || requiredTime.isZero()) {
        throw new IllegalStateException(
            "The Kafka observer Pod requires activeDeadlineSeconds, startTime, "
                + "and a positive operation duration");
      }
      if (!Instant.parse(start).plusSeconds(lifetime).isAfter(now.plus(requiredTime))) {
        throw new IllegalStateException(
            "The Kafka observer Pod does not have enough time to finish the requested operation");
      }
    }

    private void awaitReady(PodIdentity original) throws Exception {
      final var budget = OperationBudget.start(Duration.ofMinutes(2));
      while (true) {
        final var current = findPodWithin(original.name(), budget).orElseThrow(
            () -> new IllegalStateException("The created Kafka observer Pod is absent"));
        requireIdentity(current, original);
        if ("Failed".equals(current.at("/status/phase").asText())
            || "Succeeded".equals(current.at("/status/phase").asText())) {
          throw new IllegalStateException(
              "The Kafka observer Pod phase is Failed or Succeeded during readiness verification");
        }
        if (ready(current)) {
          requireReadyPod(current, original, Instant.now(), Duration.ofSeconds(90));
          return;
        }
        Thread.sleep(budget.remaining(Duration.ofMillis(250)));
      }
    }

    private void requireAvailable(PodIdentity original, Duration minimumRemaining)
        throws Exception {
      final var budget = OperationBudget.start(Duration.ofSeconds(45));
      final var current = findPodWithin(original.name(), budget).orElseThrow(
          () -> new IllegalStateException("The original Kafka observer Pod is absent"));
      requireReadyPod(current, original, Instant.now(), minimumRemaining);
    }

    private void deleteOriginal(PodIdentity original) throws Exception {
      final var budget = OperationBudget.start(Duration.ofSeconds(45));
      for (int attempts = 0; attempts < 3; attempts++) {
        final var current = findPodWithin(original.name(), budget);
        if (current.isEmpty()) {
          return;
        }
        final var options = deletionOptions(current.orElseThrow(), original);
        try {
          target.client().execute(json.writeValueAsString(options),
              budget.remaining(Duration.ofSeconds(20)), "delete", "--raw",
              "/api/v1/namespaces/" + original.namespace() + "/pods/" + original.name(),
              "-f", "-").checked();
          awaitDeletion(original, budget);
          return;
        } catch (IOException conflict) {
          if (!resourceVersionConflict(conflict) || attempts == 2) {
            throw conflict;
          }
        }
      }
    }

    private void awaitDeletion(PodIdentity original, OperationBudget budget) throws Exception {
      while (true) {
        final var observed = findPodWithin(original.name(), budget);
        if (observed.isEmpty()) {
          return;
        }
        requireIdentity(observed.orElseThrow(), original);
        Thread.sleep(budget.remaining(Duration.ofMillis(250)));
      }
    }

    /** Retries transient GET failures inside the caller's finite budget. */
    private Optional<JsonNode> findPodWithin(String name, OperationBudget budget)
        throws Exception {
      String output = null;
      while (output == null) {
        try {
          output = target.client().execute("", budget.remaining(Duration.ofSeconds(20)),
              "get", "pod", name, "--ignore-not-found", "-o", "json").checked();
        } catch (IOException unavailable) {
          if (!transientGetFailure(unavailable)) {
            throw unavailable;
          }
          Thread.sleep(budget.remaining(Duration.ofMillis(250)));
        }
      }
      return output.isBlank() ? Optional.empty() : Optional.of(json.readTree(output));
    }
  }
}
