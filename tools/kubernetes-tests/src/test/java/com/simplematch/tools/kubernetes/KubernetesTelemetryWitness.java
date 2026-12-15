package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeoutException;

/** Proves business nondependency on the standard diagnostics stack. */
final class KubernetesTelemetryWitness {
  private static final List<String> STACK = List.of("simplematch-prometheus",
      "simplematch-grafana", "simplematch-otel-collector", "simplematch-tempo");
  private static final Duration BUDGET = Duration.ofMinutes(2);

  private KubernetesTelemetryWitness() {}

  static void verify(KubernetesBusinessEnvironment.PublicOrder context,
      KubernetesFixCredentials credentials, KubernetesFixFixture.Order order,
      UUID account, List<Throwable> diagnosticFailures) throws Exception {
    final var target = context.target();
    final Path evidence = Files.createDirectory(target.run().evidence().resolve("telemetry"));
    final var audit = new KubernetesGatewayAdmissionAudit(new KubernetesPostgres(target));
    requireOpen(context, evidence.resolve("gateway-before.log"));
    try (var events = new KubernetesMatchingEvents(context, "critical-observer-telemetry")) {
      final var ioc = new KubernetesCriticalIoc(context, credentials, events, order, account);
      ioc.withPrepared("TELEMETRY-OFF-" + target.run().runId(), evidence, prepared -> {
        final var before = prepared.positions();
        try {
          stopStack(target);
          awaitAbsent(target);
        } catch (IOException | TimeoutException | AssertionError failure) {
          if (Thread.currentThread().isInterrupted()) {
            throw failure;
          }
          diagnosticFailures.add(failure);
        }
        requireOpen(context, evidence.resolve("gateway-outage.log"));
        prepared.releaseAndObserve(before);
        observeAbsence(target, diagnosticFailures);
        requireOpen(context, evidence.resolve("gateway-after.log"));
        KubernetesGatewayAdmissionAudit.requireUnchanged(audit.baseline(), audit.snapshot());
      });
    }
  }

  private static void stopStack(KubernetesScenarioTarget target) throws Exception {
    for (String name : STACK) {
      final var deployment = target.client().read("get", "deployment", name, "-o", "json");
      assertEquals(target.run().runId(),
          deployment.path("metadata").path("labels").path(OwnedNamespace.OWNER_LABEL).asText());
      assertEquals(1, deployment.at("/spec/replicas").asInt(-1));
      target.client().execute("", Duration.ofSeconds(30), "scale", "deployment/" + name,
          "--current-replicas=1", "--replicas=0").checked();
    }
  }

  static void observeAbsence(KubernetesScenarioTarget target, List<Throwable> failures)
      throws Exception {
    try {
      awaitAbsent(target);
    } catch (IOException | TimeoutException | AssertionError failure) {
      if (Thread.currentThread().isInterrupted()) {
        throw failure;
      }
      failures.add(failure);
    }
  }

  private static void awaitAbsent(KubernetesScenarioTarget target) throws Exception {
    final String selector = "app.kubernetes.io/component=observability,"
        + OwnedNamespace.OWNER_LABEL + "=" + target.run().runId();
    target.client().execute("", BUDGET, "wait", "--for=delete", "pods",
        "-l", selector, "--timeout=120s").checked();
    final var pods = target.client().read("get", "pods", "-l", selector, "-o", "json")
        .required("items");
    assertTrue(pods.isArray() && pods.isEmpty(), "Owned telemetry pods did not stop");
    for (String name : STACK) {
      final var deployment = target.client().read("get", "deployment", name, "-o", "json");
      assertEquals(target.run().runId(),
          deployment.path("metadata").path("labels").path(OwnedNamespace.OWNER_LABEL).asText());
      assertEquals(0, deployment.at("/spec/replicas").asInt(-1));
    }
  }

  private static void requireOpen(KubernetesBusinessEnvironment.PublicOrder context, Path log)
      throws Exception {
    final var target = context.target();
    try (var forward = target.client().forward("pod/" + target.gatewayPod(), 8080, log)) {
      final var status = context.admission().status(forward.port(), Duration.ofSeconds(15));
      assertEquals("OPEN", status.path("gateState").asText());
      assertTrue(status.at("/tradingSystemStatus/openEligible").asBoolean());
    }
  }
}
