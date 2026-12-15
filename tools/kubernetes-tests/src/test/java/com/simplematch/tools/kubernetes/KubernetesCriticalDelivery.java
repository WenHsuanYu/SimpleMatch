package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.simplematch.quickfixgateway.fix.PreparedFixSubmission.PreparedSession;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeoutException;

/**
 * Holds one accepted order, proves actual fail-closed ingress, and recovers delivery after DB loss.
 */
final class KubernetesCriticalDelivery implements AutoCloseable {
  private final KubernetesBusinessEnvironment.PublicOrder context;
  private final KubernetesMatchingEvents events;
  private final Map<String, String> variables;
  private final KubernetesPostgres postgres;
  private final KubernetesConnectors connectors;
  private final ObjectMapper json = new ObjectMapper();
  private final String postgresUid;
  private final long deadline = System.nanoTime() + Duration.ofMinutes(3).toNanos();
  private JsonNode held;
  private boolean riskPaused;
  private boolean postgresStopped;
  private String matchingUid;
  private int matchingReplicas;
  private boolean matchingStopped;

  KubernetesCriticalDelivery(KubernetesBusinessEnvironment.PublicOrder context,
      KubernetesMatchingEvents events, Map<String, String> variables) throws Exception {
    this.context = context;
    this.events = events;
    this.variables = Map.copyOf(variables);
    postgres = new KubernetesPostgres(context.target());
    connectors = new KubernetesConnectors(context.target());
    final var database =
        context.target().client().read("get", "statefulset", "postgres", "-o", "json");
    if (!context
            .target()
            .run()
            .runId()
            .equals(
                database.path("metadata").path("labels").path(OwnedNamespace.OWNER_LABEL).asText())
        || database.path("spec").path("replicas").asInt() != 1) {
      throw new IllegalStateException("database fault requires this run's single PostgreSQL owner");
    }
    postgresUid = database.path("metadata").path("uid").asText();
  }

  void prepare() throws Exception {
    riskPaused = true;
    connectors.setState("risk-service-outbox", "PAUSED");
    held = events.positions();
  }

  KubernetesOrderFacts recover(PreparedSession session, Path fix) throws Exception {
    final var admission = postgres.await(sql("resting-buy-admission.sql"), variables,
        value -> "ACCEPTED".equals(value.path("state").asText()), remaining());
    final int partition = admission.required("routingPartition").asInt();
    final int replicas = KubernetesExpectedTopology.from(context).partitionCount();
    assertEquals(replicas - 1, partition, "fault must target the last StatefulSet ordinal");
    assertEquals(1, admission.path("count").asInt());
    assertEquals(1, admission.path("outboxCount").asInt());
    final long start = end(held, "matchingCommands", partition);
    assertEquals(held.required("matchingCommands"),
        events.positions(remaining()).required("matchingCommands"),
        "the accepted command must still be held before failure injection");
    final var stopped = stopMatchingOwner(partition, replicas);
    verifyRejectedWhileHeld(session, fix);
    final var published = publishHeldCommand(partition, start);
    final var observed = recoverWhilePostgresAbsent(admission, stopped, published);
    restorePostgres();
    return completeDelivery(admission, observed, session);
  }

  private StoppedMatching stopMatchingOwner(int partition, int replicas) throws Exception {
    final var target = context.target();
    final String podName = "matching-" + partition;
    final String leaseName = "matching-partition-" + String.format(Locale.ROOT, "%02d", partition);
    final var before = matchingResource("pod", podName);
    final var claim = matchingResource("pvc", "matching-baseline-" + podName);
    final var lease = matchingResource("lease", leaseName);
    final String oldHolder = lease.path("spec").path("holderIdentity").asText();
    assertTrue(oldHolder.startsWith(podName + ":" + uid(before) + ":"));
    final var statefulSet = matchingResource("statefulset", "matching");
    assertEquals(replicas, statefulSet.path("spec").path("replicas").asInt(-1));
    matchingUid = uid(statefulSet);
    matchingReplicas = replicas;
    assertTrue(java.util.stream.StreamSupport.stream(
        before.path("metadata").path("ownerReferences").spliterator(), false)
        .anyMatch(owner -> matchingUid.equals(owner.path("uid").asText())
            && owner.path("controller").asBoolean()));
    final var otherOwners = otherMatchingOwners(partition);
    assertEquals(partition, otherOwners.size());
    matchingStopped = true;
    scaleMatching(replicas - 1, remaining());
    target.client().execute("", remaining(), "wait", "--for=delete", "pod/" + podName,
        "--timeout=180s").checked();
    target.client().execute("", remaining(), "wait",
        "--for=jsonpath={.status.readyReplicas}=" + partition,
        "statefulset/matching", "--timeout=180s").checked();
    final var released = matchingResource("lease", leaseName);
    assertEquals(uid(lease), uid(released));
    assertEquals("", released.path("spec").path("holderIdentity").asText());
    assertEquals(uid(claim), uid(matchingResource("pvc", "matching-baseline-" + podName)));
    assertEquals(otherOwners, otherMatchingOwners(partition));
    return new StoppedMatching(partition, podName, leaseName, uid(before), uid(claim),
        claim.path("spec").path("volumeName").deepCopy(), uid(lease), oldHolder, otherOwners);
  }

  private void verifyRejectedWhileHeld(PreparedSession session, Path fix) throws Exception {
    final var target = context.target();
    try (var management = target.client().forward("pod/" + target.gatewayPod(), 8080,
        fix.resolve("paused-management-forward.log"))) {
      requirePausedIngress(management.port());
      final var rejection = session.reject(Math.toIntExact(remaining().toSeconds()));
      assertEquals('8', rejection.execType());
      assertEquals('8', rejection.ordStatus());
      assertEquals("REJ-" + variables.get("cl_ord_id"), rejection.clOrdId());
    }
    final var rejected = new HashMap<>(variables);
    rejected.put("cl_ord_id", "REJ-" + variables.get("cl_ord_id"));
    final String rejectionSql =
        "SELECT count(*) FROM risk_service.admission_journal "
            + "WHERE account_id = :'account_id'::uuid AND cl_ord_id = :'cl_ord_id';";
    assertEquals("0", postgres.execute(rejectionSql, rejected, remaining()).strip());
    assertEquals(held.required("matchingCommands"),
        events.positions(remaining()).required("matchingCommands"));
  }

  private PublishedBoundary publishHeldCommand(int partition, long start) throws Exception {
    connectors.setState("risk-service-outbox", "RUNNING", remaining());
    riskPaused = false;
    JsonNode published;
    do {
      published = events.positions(remaining());
      if (end(published, "matchingCommands", partition) > start) {
        break;
      }
      Thread.sleep(250);
    } while (true);
    final long commandEnd = end(published, "matchingCommands", partition);
    assertEquals(held.required("matchingEventsTopicId"),
        published.required("matchingEventsTopicId"));
    for (int other = 0; other < partition; other++) {
      assertEquals(end(held, "matchingCommands", other),
          end(published, "matchingCommands", other));
    }
    final long eventStart = end(held, "matchingEvents", partition);
    assertEquals(eventStart, end(published, "matchingEvents", partition));
    return new PublishedBoundary(start, commandEnd, eventStart);
  }

  private JsonNode recoverWhilePostgresAbsent(JsonNode admission, StoppedMatching stopped,
      PublishedBoundary published) throws Exception {
    final var target = context.target();
    final int partition = stopped.partition();
    final String podName = stopped.podName();
    final long eventStart = published.eventStart();
    postgresStopped = true;
    scalePostgres(0, remaining());
    target.client().execute("", remaining(), "wait", "--for=delete", "pod/postgres-0",
        "--timeout=180s").checked();
    assertEquals(0, postgresPods());
    final var absent = events.positions(remaining());
    assertEquals(held.required("matchingEventsTopicId"), absent.required("matchingEventsTopicId"));
    assertEquals(eventStart, end(absent, "matchingEvents", partition));
    restoreMatching(remaining());
    final var after = matchingResource("pod", podName);
    assertNotEquals(stopped.podUid(), uid(after));
    assertEquals(stopped.otherOwners(), otherMatchingOwners(partition));
    final var afterClaim = matchingResource("pvc", "matching-baseline-" + podName);
    assertEquals(stopped.claimUid(), uid(afterClaim));
    assertEquals(stopped.volumeName(), afterClaim.path("spec").path("volumeName"));
    final var observation = events.observeAccepted(admission, eventStart,
        held.required("matchingCommands"));
    remaining();
    final var observed = observation.required("event");
    final var command = observation.required("command");
    KubernetesCriticalIoc.requireCommandObservation(admission, command, held,
        UUID.fromString(variables.get("account_id")));
    assertEquals(admission.required("outboxPayloadSha256"), command.required("payloadSha256"));
    final long input = observed.required("context").required("sourceInputOffset").asLong();
    assertEquals(command.required("offset").asLong(), input);
    assertTrue(input >= published.commandStart() && input < published.commandEnd());
    final var runtime = target.matchingRuntime(after);
    remaining();
    assertTrue(KubernetesMatchingCrash.recoveredSuccessor(runtime, podName, uid(after),
        stopped.oldHolder(), partition, input));
    final var successor = matchingResource("lease", stopped.leaseName());
    assertEquals(stopped.leaseUid(), uid(successor));
    assertEquals(runtime.path("admission").path("owner_id").asText(),
        successor.path("spec").path("holderIdentity").asText());
    assertEquals(0, postgresPods(), "Matching must publish while PostgreSQL has no Pod");
    assertEquals(held.required("matchingEventsTopicId"),
        events.positions(remaining()).required("matchingEventsTopicId"));
    return observed;
  }

  private KubernetesOrderFacts completeDelivery(JsonNode admission, JsonNode observed,
      PreparedSession session) throws Exception {
    final var durableVariables = new HashMap<>(variables);
    durableVariables.put("order_id", admission.required("orderId").asText());
    durableVariables.put("event_id", observed.required("eventId").asText());
    final var durable =
        postgres.await(
            sql("resting-buy-durable-state.sql"),
            durableVariables,
            value ->
                List.of("persistence", "account", "quickfix").stream()
                    .allMatch(owner -> value.path("events").path(owner + "Count").asInt() == 1),
            remaining());
    final String deliverySql;
    try (var resource = java.util.Objects.requireNonNull(
        getClass().getResourceAsStream("/backend-acceptance/gateway-delivery.sql"))) {
      deliverySql = new String(resource.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
    }
    final var delivery = postgres.await(deliverySql, variables,
        value -> "SENT".equals(value.path("status").asText()), remaining());
    assertEquals(observed.path("eventId"), delivery.path("eventId"));
    final var completed = session.awaitDelivery(delivery.required("execId").asText(),
        Math.toIntExact(remaining().toSeconds()));
    final var finalAdmission =
        json.readTree(postgres.execute(sql("resting-buy-admission.sql"), variables, remaining()));
    assertEquals(admission.path("commandId"), finalAdmission.path("commandId"));
    final var facts = new KubernetesOrderFacts(finalAdmission, delivery, durable, completed);
    remaining();
    return facts;
  }

  private record StoppedMatching(int partition, String podName, String leaseName, String podUid,
      String claimUid, JsonNode volumeName, String leaseUid, String oldHolder,
      Map<String, String> otherOwners) {}

  private record PublishedBoundary(long commandStart, long commandEnd, long eventStart) {}

  private void requirePausedIngress(int port) throws Exception {
    do {
      final var status = context.admission().status(port, remaining());
      if ("NEW_ORDERS_PAUSED".equals(status.path("gateState").asText())) {
        return;
      }
      Thread.sleep(250);
    } while (true);
  }

  private JsonNode matchingResource(String kind, String name) throws Exception {
    return context.target().client().readWithin(remaining(), "get", kind, name, "-o", "json");
  }

  private Map<String, String> otherMatchingOwners(int partition) throws Exception {
    final var target = context.target();
    final var pods = target.client().readWithin(remaining(), "get", "pods", "-l",
        "app.kubernetes.io/name=matching," + OwnedNamespace.OWNER_LABEL + "="
            + target.run().runId(), "-o", "json");
    final var owners = new HashMap<String, String>();
    for (var pod : pods.required("items")) {
      final String name = pod.required("metadata").required("name").asText();
      if (!name.equals("matching-" + partition)) {
        owners.put(name, uid(pod));
      }
    }
    return Map.copyOf(owners);
  }

  private static String uid(JsonNode resource) {
    final String value = resource.path("metadata").path("uid").asText();
    assertTrue(!value.isBlank(), "resource UID must be observed");
    return value;
  }

  private void scaleMatching(int replicas, Duration duration) throws Exception {
    final var budget = OperationBudget.start(duration);
    final var target = context.target();
    final var namespace = target.client().readWithin(budget.remaining(), "get", "namespace",
        target.namespace(), "-o", "json");
    final var current = target.client().readWithin(budget.remaining(),
        "get", "statefulset", "matching", "-o", "json");
    final int observed = current.path("spec").path("replicas").asInt(-1);
    if (!target.namespaceUid().equals(namespace.path("metadata").path("uid").asText())
        || !matchingUid.equals(current.path("metadata").path("uid").asText())
        || !target.run().runId().equals(current.path("metadata").path("labels")
            .path(OwnedNamespace.OWNER_LABEL).asText())
        || (observed != matchingReplicas && observed != matchingReplicas - 1)) {
      throw new IllegalStateException("Matching scale target no longer matches this run");
    }
    if (observed != replicas) {
      target.client().execute("", budget.remaining(), "scale", "statefulset/matching",
          "--current-replicas=" + observed, "--replicas=" + replicas,
          "--resource-version=" + current.path("metadata").path("resourceVersion").asText())
          .checked();
    }
  }

  private void restoreMatching(Duration duration) throws Exception {
    if (matchingStopped) {
      final var budget = OperationBudget.start(duration);
      scaleMatching(matchingReplicas, budget.remaining());
      context.target().client().execute("", budget.remaining(), "wait",
          "--for=jsonpath={.status.readyReplicas}=" + matchingReplicas,
          "statefulset/matching", "--timeout=180s").checked();
      matchingStopped = false;
    }
  }

  private int postgresPods() throws Exception {
    return context.target().client().readWithin(remaining(), "get", "pods", "-l",
        "app.kubernetes.io/name=postgres," + OwnedNamespace.OWNER_LABEL + "="
            + context.target().run().runId(), "-o", "json").path("items").size();
  }

  private void scalePostgres(int replicas) throws Exception {
    scalePostgres(replicas, Duration.ofSeconds(45));
  }

  private void scalePostgres(int replicas, Duration duration) throws Exception {
    final var budget = OperationBudget.start(duration);
    final var target = context.target();
    final var current = target.client().readWithin(budget.remaining(),
        "get", "statefulset", "postgres", "-o", "json");
    if (!postgresUid.equals(current.path("metadata").path("uid").asText())) {
      throw new IllegalStateException(
          "The PostgreSQL StatefulSet UID differs from the recorded UID. Scaling is blocked.");
    }
    target.client().execute("", budget.remaining(), "scale", "statefulset/postgres",
        "--replicas=" + replicas).checked();
  }

  private void restorePostgres() throws Exception {
    if (postgresStopped) {
      scalePostgres(1);
      context
          .target()
          .client()
          .waitFor("jsonpath={.status.readyReplicas}=1", "statefulset/postgres");
      postgresStopped = false;
    }
  }

  private static long end(JsonNode positions, String topic, int partition) {
    return java.util.stream.StreamSupport.stream(
        positions.required(topic).required("partitions").spliterator(), false)
        .filter(value -> value.required("partition").asInt() == partition)
        .mapToLong(value -> value.required("offset").asLong()).findFirst().orElseThrow();
  }

  private String sql(String name) throws Exception {
    return Files.readString(context.settings().root()
        .resolve("scripts/end-to-end/critical-consumers/sql").resolve(name));
  }

  private Duration remaining() throws TimeoutException {
    final long nanos = deadline - System.nanoTime();
    if (nanos <= 0) {
      throw new TimeoutException("critical delivery recovery exceeded three minutes");
    }
    return Duration.ofNanos(nanos);
  }

  /** Restores this run's workloads and connector even when the scenario was interrupted. */
  @Override
  public void close() throws Exception {
    final boolean interrupted = Thread.interrupted();
    try {
      KubernetesTeardown.clean(this::restorePostgres, () -> KubernetesTeardown.clean(
          () -> restoreMatching(Duration.ofMinutes(3)), () -> {
            if (riskPaused) {
              connectors.setState("risk-service-outbox", "RUNNING");
              riskPaused = false;
            }
          }));
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }
}
