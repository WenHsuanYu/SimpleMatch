package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;

/** Orchestrates the Local #252 experiment through public FIX and controlled CDC recovery. */
final class KubernetesMarketDataPressure {
  private static final String OLD_SLOT = KubernetesMarketDataPressureProof.OLD_SLOT;
  private static final String NEW_SLOT = KubernetesMarketDataPressureProof.NEW_SLOT;
  private final KubernetesBusinessEnvironment.PublicOrder context;
  private final KubernetesPostgres postgres;
  private final KubernetesCriticalIoc ioc;
  private final KubernetesMarketDataPressureResources resources;
  private final KubernetesMarketDataPressureRecovery recovery;
  private final KubernetesMarketDataPressureRuntime runtime;
  private final KubernetesMarketDataPressureOrders orders;
  private final KubernetesMarketDataPressureAdmissionHistory admissionHistory;
  private final KubernetesQueryExecution queryExecution;
  private final KubernetesMarketDataPressureProof proof;
  private final Path evidence;
  private final ObjectMapper json = new ObjectMapper();

  KubernetesMarketDataPressure(
      KubernetesBusinessEnvironment.PublicOrder context,
      KubernetesFixCredentials credentials,
      KubernetesMatchingEvents events,
      RestingBuyKubernetesTest.Order order,
      UUID seller,
      KubernetesQueryExecution queryExecution)
      throws Exception {
    this.context = context;
    this.queryExecution = queryExecution;
    recovery = new KubernetesMarketDataPressureRecovery(context);
    runtime = new KubernetesMarketDataPressureRuntime(context);
    postgres = new KubernetesPostgres(context.target());
    proof = new KubernetesMarketDataPressureProof(postgres);
    resources = new KubernetesMarketDataPressureResources(context.target(), postgres);
    ioc = new KubernetesCriticalIoc(context, credentials, events, order, seller);
    evidence =
        Files.createDirectory(context.target().run().evidence().resolve("market-data-pressure"));
    admissionHistory = new KubernetesMarketDataPressureAdmissionHistory(postgres);
    save("gateway-operation-audit-baseline", admissionHistory.baseline());
    orders =
        new KubernetesMarketDataPressureOrders(
            postgres, seller, context.target().run().runId(), evidence);
  }

  /** Advances only after each sampled interval and actual critical observation succeeds. */
  void verify() throws Exception {
    assertFalse(
        context.settings().retain(),
        "Pressure experiment requires disposable cleanup even after an interrupted phase");
    final var healthy = begin("healthy", false, false);
    assertTrue(healthy.before().slot(OLD_SLOT).active());
    proof.awaitProjection(critical("healthy"));
    final var healthyAfter = finish(healthy);
    assertTrue(healthyAfter.outboxRows() > healthy.before().outboxRows());
    assertTrue(healthyAfter.slot(OLD_SLOT).active());

    maintenance("stop-capture", false, false, recovery::stopCapture);
    final var outage = begin("outage", false, false);
    proof.awaitProjection(critical("outage"));
    final var outageAfter = finish(outage);
    KubernetesMarketDataPressureProof.requireInterrupted(outage.before(), outageAfter);
    resources.calibrate(healthy.before(), healthyAfter, outage.before(), outageAfter);
    save("measured-budget", resources.budget());
    requireAction(outageAfter);

    maintenance("fence-writers", false, true, recovery::fenceWriters);
    final String pinnedSegment =
        postgres
            .execute(
                """
                SELECT pg_walfile_name(restart_lsn) FROM pg_replication_slots
                WHERE slot_name = 'market_data_projection_outbox';
                """,
                Map.of())
            .strip();
    assertTrue(pinnedSegment.matches("[0-9A-F]{24}"), "Missing original retained WAL segment");
    assertTrue(resources.sample().segments().contains(pinnedSegment));
    // A segment switch provides a bounded WAL boundary, while real public IOC
    // transactions advance the critical CDC writers beyond that boundary.
    maintenance(
        "switch-wal", true, true, () -> postgres.execute("SELECT pg_switch_wal();", Map.of()));
    maintenance(
        "checkpoint-after-switch", true, true, () -> postgres.execute("CHECKPOINT;", Map.of()));
    final var fenced = begin("fenced-critical", true, true);
    final var fencedEvent = critical("fenced-critical");
    proof.assertProjectionAbsent(fencedEvent.eventId());
    final var fencedAfter = finish(fenced);
    assertEquals(fenced.before().outboxRows(), fencedAfter.outboxRows());
    KubernetesMarketDataPressureProof.requireStoppedSlot(fenced.before(), fencedAfter);
    maintenance(
        "checkpoint-before-retire", true, true, () -> postgres.execute("CHECKPOINT;", Map.of()));
    proof.awaitCriticalPast(pinnedSegment);
    maintenance("retire-slot", true, true, recovery::retireSlot);
    maintenance(
        "checkpoint-after-retire", true, true, () -> postgres.execute("CHECKPOINT;", Map.of()));

    final var protectedWork = begin("protected", false, true);
    final var protectedEvent = critical("protected");
    proof.assertProjectionAbsent(protectedEvent.eventId());
    final var protectedAfter = finish(protectedWork);
    KubernetesMarketDataPressureProof.requireProtected(protectedWork.before(), protectedAfter);
    assertFalse(
        protectedAfter.segments().contains(pinnedSegment),
        "Original retained WAL segment has not been released or recycled");

    maintenance("recover-retained", true, true, recovery::recoverRetained);
    maintenance("resume-writers", true, false, recovery::resumeWriters);
    final var recovered = begin("recovered", true, false);
    proof.awaitProjection(fencedEvent);
    proof.awaitProjection(protectedEvent);
    proof.awaitProjection(critical("recovered"));
    recovery.verifyHandoff();
    final var recoveredAfter = finish(recovered);
    assertTrue(recoveredAfter.slot(NEW_SLOT).active());
    assertFalse(KubernetesMarketDataPressureProof.hasSlot(recoveredAfter, OLD_SLOT));
    orders.verifyBoundary("final");
    save("complete", Map.of("status", "PASS", "retiredSegment", pinnedSegment));
  }

  private void requireAction(KubernetesMarketDataPressureResources.Sample first) throws Exception {
    var current = first;
    assertEquals(
        KubernetesMarketDataPressureResources.Decision.WARN,
        resources.budget().assess(current),
        "Measured outage must reach the warning envelope before another interval");
    for (int index = 1; index <= 2; index++) {
      final String phase = "outage-" + index;
      final var work = begin(phase, false, false);
      if (resources.budget().assess(work.before())
          == KubernetesMarketDataPressureResources.Decision.PROTECT) {
        current = finish(work);
        break;
      }
      proof.awaitProjection(critical(phase));
      current = finish(work);
      KubernetesMarketDataPressureProof.requireInterrupted(work.before(), current);
      if (resources.budget().assess(current)
          == KubernetesMarketDataPressureResources.Decision.PROTECT) {
        break;
      }
    }
    assertEquals(
        KubernetesMarketDataPressureResources.Decision.PROTECT,
        resources.budget().assess(current),
        "Bounded real workload did not reach the measured protective threshold");
    save("action-decision", current);
  }

  private KubernetesMarketDataPressureProof.Source critical(String phase) throws Exception {
    final var phaseEvidence = Files.createDirectory(evidence.resolve(phase));
    final var target = context.target();
    final var report = json.createObjectNode();
    try (var forward =
        target
            .client()
            .forward(
                "pod/" + target.gatewayPod(),
                8080,
                phaseEvidence.resolve("management-forward.log"))) {
      ioc.withPrepared(
          "MD252-" + phase + "-" + target.run().runId(),
          phaseEvidence,
          prepared -> {
            final var before = context.admission().status(forward.port(), Duration.ofSeconds(15));
            KubernetesMarketDataPressureEvidence.requireOpen(before);
            report.set("admissionBefore", DiagnosticText.redact(before));
            final var observed = prepared.releaseAndObserve(prepared.positions(), "md252-" + phase);
            observed.forEach(report::set);
            final var after = context.admission().status(forward.port(), Duration.ofSeconds(15));
            KubernetesMarketDataPressureEvidence.requireOpen(after);
            report.set("admissionAfter", DiagnosticText.redact(after));
            Files.write(phaseEvidence.resolve("critical.json"), json.writeValueAsBytes(report));
          });
    }
    final var matching = report.required("matchingEvent");
    final var source = new KubernetesMarketDataPressureProof.Source(
        matching.required("eventId").asText(), matching.required("payloadSha256").asText());
    orders.verify(phase, report.required("admission"));
    return source;
  }

  private void maintenance(
      String phase, boolean beforeFenced, boolean afterFenced, CheckedAction action)
      throws Exception {
    final var work = begin(phase, true, beforeFenced);
    action.run();
    finish(work, afterFenced);
  }

  private PhaseWork begin(String phase, boolean maintenance, boolean fenced) throws Exception {
    observeAdmission(phase + "-before");
    verifyQuery(phase + "-before");
    final var runtimeBefore = runtime.sample(fenced);
    save(phase + "-runtime-before", runtimeBefore);
    final var work = resources.before(phase, maintenance);
    save(phase + "-before", work);
    return new PhaseWork(work, runtimeBefore, fenced);
  }

  private KubernetesMarketDataPressureResources.Sample finish(PhaseWork work) throws Exception {
    return finish(work, work.fenced());
  }

  private KubernetesMarketDataPressureResources.Sample finish(PhaseWork work, boolean afterFenced)
      throws Exception {
    final var after = resources.after(work.storage());
    final String phase = work.storage().phase();
    save(phase + "-after", after);
    final var runtimeAfter = runtime.sample(afterFenced);
    save(phase + "-runtime-after", runtimeAfter);
    save(
        phase + "-runtime-interval",
        KubernetesMarketDataPressureRuntime.phaseInterval(
            work.runtimeBefore(), runtimeAfter, work.fenced(), afterFenced));
    orders.verifyBoundary(phase);
    verifyQuery(phase + "-after");
    observeAdmission(phase + "-after");
    return after;
  }

  /** Verifies the post-cross authenticated Query business view during every CDC phase. */
  private void verifyQuery(String phase) throws Exception {
    queryExecution.replayed("md252-" + phase);
  }

  /** Observes without issuing an operator OPEN; samples bound maintenance and work intervals. */
  private void observeAdmission(String phase) throws Exception {
    final var target = context.target();
    try (var forward = target.client().forward(
        "pod/" + target.gatewayPod(), 8080,
        evidence.resolve("admission-" + phase + "-forward.log"))) {
      final var status = context.admission().status(forward.port(), Duration.ofSeconds(15));
      save("admission-" + phase, DiagnosticText.redact(status));
      final var history = admissionHistory.snapshot();
      save("gateway-operation-audit-" + phase, history);
      KubernetesMarketDataPressureEvidence.requireOpen(status);
      KubernetesMarketDataPressureAdmissionHistory.requireUnchanged(
          admissionHistory.baseline(), history);
    }
  }

  private record PhaseWork(
      KubernetesMarketDataPressureResources.Work storage,
      KubernetesMarketDataPressureRuntime.Sample runtimeBefore,
      boolean fenced) {
    KubernetesMarketDataPressureResources.Sample before() {
      return storage.before();
    }
  }

  private void save(String name, Object value) throws Exception {
    Files.write(evidence.resolve(name + ".json"), json.writeValueAsBytes(value));
  }

  @FunctionalInterface
  private interface CheckedAction {
    void run() throws Exception;
  }
}
