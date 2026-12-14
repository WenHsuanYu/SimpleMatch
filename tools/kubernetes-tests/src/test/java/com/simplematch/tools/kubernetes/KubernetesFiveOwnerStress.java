package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.marketreference.ArtifactInstrument;
import com.simplematch.marketreference.InstrumentEligibility;
import com.simplematch.marketreference.InstrumentRef;
import com.simplematch.marketreference.MarketReferenceArtifact;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.marketreference.RoutingAssignment;
import com.simplematch.quickfixgateway.fix.PreparedFixSubmission;
import com.simplematch.quickfixgateway.fix.PreparedFixSubmission.IocOrder;
import com.simplematch.quickfixgateway.fix.PreparedFixSubmission.IocReceipt;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

/** Gate 4's bounded, actual public IOC load across all five pinned Matching owners. */
final class KubernetesFiveOwnerStress {
  private static final int OWNERS = 5;
  private static final int ORDERS_PER_OWNER = 50;
  private static final int WAVE = 25;
  private static final Duration CONVERGENCE = Duration.ofMinutes(3);

  private KubernetesFiveOwnerStress() {}

  record Planned(int partition, IocOrder order) {}

  /** Selects distinct real eligible instruments and interleaves every wave across all owners. */
  static List<Planned> plan(MarketReferenceArtifact artifact, UUID account, String runId,
      InstrumentRef excluded) {
    if (artifact.routingPolicy().partitionCount() != OWNERS) {
      throw new IllegalArgumentException("Stress requires the five-owner approved artifact");
    }
    final var routes = artifact.routingPolicy().assignments().stream().collect(
        Collectors.toUnmodifiableMap(
            RoutingAssignment::instrument, RoutingAssignment::partitionId));
    final var eligible = artifact.marketSnapshot().instruments().stream()
        .filter(value -> "XTAI".equals(value.instrument().venueMic()))
        .filter(value -> value.eligibility() == InstrumentEligibility.ELIGIBLE)
        .filter(value -> value.referencePriceUnits() != null)
        .filter(value -> !value.instrument().equals(excluded))
        .sorted(Comparator.comparing(ArtifactInstrument::instrument)).toList();
    final var lanes = new ArrayList<List<ArtifactInstrument>>(OWNERS);
    for (int partition = 0; partition < OWNERS; partition++) {
      final int owner = partition;
      final var lane = eligible.stream()
          .filter(value -> routes.getOrDefault(value.instrument(), -1) == owner)
          .limit(ORDERS_PER_OWNER).toList();
      if (lane.size() != ORDERS_PER_OWNER) {
        throw new IllegalArgumentException(
            "Not enough real instruments for Matching owner " + owner);
      }
      lanes.add(lane);
    }
    final var planned = new ArrayList<Planned>(OWNERS * ORDERS_PER_OWNER);
    for (int round = 0; round < ORDERS_PER_OWNER; round++) {
      for (int partition = 0; partition < OWNERS; partition++) {
        final var instrument = lanes.get(partition).get(round);
        final var rule = artifact.marketRules().rules().stream()
            .filter(value -> value.ruleId().equals(instrument.marketRuleId()))
            .findFirst().orElseThrow();
        planned.add(new Planned(partition, new IocOrder(
            "STRESS-" + runId + "-" + partition + "-" + round,
            account, instrument.instrument().symbol(), rule.boardLotShares(),
            instrument.referencePriceUnits())));
      }
    }
    return List.copyOf(planned);
  }

  static void verify(KubernetesBusinessEnvironment.PublicOrder context,
      KubernetesFixCredentials credentials, UUID account, InstrumentRef excluded, Path fixState)
      throws Exception {
    final var target = context.target();
    final var evidence = Files.createDirectory(target.run().evidence().resolve("gate4-stress"));
    final var reference = context.input().artifact();
    final var planned = plan(reference.artifact(), account, target.run().runId(), excluded);
    write(evidence.resolve("planned.json"), planned);
    final var postgres = new KubernetesPostgres(target);
    final var variables = Map.of("account_id", account.toString(),
        "trading_day", context.settings().day().toString(),
        "now_ms", Long.toString(System.currentTimeMillis()));
    postgres.execute(Files.readString(context.settings().root().resolve(
        "scripts/end-to-end/critical-consumers/sql/account-limit-fixture.sql")), variables);
    context.admission().open(target, "gate4-stress");
    final var audit = new KubernetesGatewayAdmissionAudit(postgres);
    write(evidence.resolve("gateway-audit-before.json"), audit.baseline());
    final var memory = new LocalMemoryEvidence(context.settings(), target);
    memory.sample("stress-before");
    final List<IocReceipt> receipts;
    try {
      receipts = runBatch(context, credentials, fixState, evidence, planned, memory, audit);
    } catch (Exception | AssertionError failure) {
      try {
        write(evidence.resolve("gateway-audit-after.json"), audit.snapshot());
      } catch (Exception diagnosticFailure) {
        failure.addSuppressed(diagnosticFailure);
      }
      throw failure;
    }
    final var facts = postgres.await(stressSql(), variables,
        value -> value.path("rows").size() >= planned.size(), CONVERGENCE);
    write(evidence.resolve("durable-facts.json"), facts);
    final var sourceNext = requireFacts(planned, receipts, facts,
        reference.identity().contentSha256(),
        reference.artifact().metadata().routingAlgorithmVersion(),
        context.settings().day().toString());
    try (var events = new KubernetesMatchingEvents(context, "critical-observer-stress")) {
      awaitWaveDrained(target, events, planned.size() / WAVE);
      final var proof = new KubernetesUnifiedSourceCompletenessOracle(events, postgres).verify();
      assertEquals(OWNERS, proof.partitions().size());
      write(evidence.resolve("source-proof.json"), proof);
      final var committed = events.transport().request("matching-committed-positions", "",
          Duration.ofSeconds(35));
      final var positions = events.positions();
      write(evidence.resolve("matching-committed.json"), committed);
      write(evidence.resolve("source-positions.json"), positions);
      for (int partition = 0; partition < OWNERS; partition++) {
        final var position = committed.at("/partitions/" + partition);
        final var source = positions.at("/matchingCommands/partitions/" + partition);
        assertEquals(partition, position.path("partition").asInt(-1));
        assertEquals(sourceNext[partition], position.path("committedOffset").asLong(-1));
        assertEquals(partition, source.path("partition").asInt(-1));
        assertEquals(sourceNext[partition], source.path("offset").asLong(-1));
      }
    }
    KubernetesGatewayAdmissionAudit.requireAllowedInterwaveTransitions(
        audit.baseline(), audit.snapshot());
    try (var forward = target.client().forward("pod/" + target.gatewayPod(), 8080,
        evidence.resolve("gateway-forward.log"))) {
      var status = context.admission().status(forward.port(), Duration.ofSeconds(15));
      if (!"OPEN".equals(status.path("gateState").asText())) {
        status = context.admission().reopenAfterDrained(forward.port(), Duration.ofSeconds(30));
      }
      write(evidence.resolve("gateway-after.json"), DiagnosticText.redact(status));
      assertEquals("OPEN", status.path("gateState").asText());
      assertTrue(status.path("tradingSystemStatus").path("openEligible").asBoolean());
    }
    final var afterAudit = audit.snapshot();
    write(evidence.resolve("gateway-audit-after.json"), afterAudit);
    KubernetesGatewayAdmissionAudit.requireLoadTransitions(audit.baseline(), afterAudit);
    memory.sample("stress-after");
    target.client().requireMatchingFleet(target.namespace(),
        "simplematch-matching:" + context.settings().tag(),
        evidence.resolve("matching-fleet-after.log"));
    assertEquals(fleetIdentity(target.run().evidence()
        .resolve("matching-fleet-initial.log.resources.json")),
        fleetIdentity(evidence.resolve("matching-fleet-after.log.resources.json")),
        "The five Matching Pods, containers, Leases and PVCs must survive the no-fault load");
    RiskCommandDeployment.requireBusinessTopicsUnchanged(target, "after-stress");
    write(evidence.resolve("complete.json"), Map.of("orders", planned.size(),
        "owners", OWNERS, "committedNext", sourceNext));
  }

  private static Map<String, String> fleetIdentity(Path receipt) throws Exception {
    final var resources = new ObjectMapper().readTree(receipt.toFile()).required("items");
    final var result = new HashMap<String, String>();
    for (var resource : resources) {
      final String name = resource.at("/metadata/name").asText();
      final String kind = resource.path("kind").asText();
      if (("Pod".equals(kind) && name.matches("matching-[0-4]"))
          || ("Lease".equals(kind) && name.matches("matching-partition-0[0-4]"))
          || ("PersistentVolumeClaim".equals(kind)
              && name.matches("matching-baseline-matching-[0-4]"))) {
        final String uid = resource.at("/metadata/uid").asText();
        assertTrue(!uid.isBlank());
        String incarnation = uid;
        if ("Pod".equals(kind)) {
          final var containers = resource.at("/status/containerStatuses");
          assertTrue(containers.isArray() && !containers.isEmpty());
          final var containerIdentities = new TreeMap<String, String>();
          for (var container : containers) {
            final String id = container.path("containerID").asText();
            final String containerName = container.path("name").asText();
            final int restarts = container.path("restartCount").asInt(-1);
            assertTrue(!id.isBlank() && !containerName.isBlank() && restarts >= 0);
            assertTrue(containerIdentities.putIfAbsent(containerName, id + ":" + restarts) == null);
          }
          incarnation += ":" + containerIdentities;
        } else if ("Lease".equals(kind)) {
          final String holder = resource.at("/spec/holderIdentity").asText();
          assertTrue(!holder.isBlank());
          incarnation += ":" + holder;
        }
        assertTrue(result.putIfAbsent(kind + "/" + name, incarnation) == null);
      }
    }
    assertEquals(OWNERS * 3, result.size());
    return Map.copyOf(result);
  }

  /** Verifies exactly five source positions after one completed 25-order wave. */
  static boolean waveDrained(int completedWaves, Map<Integer, Long> physicalEnds,
      JsonNode commits) {
    assertTrue(completedWaves > 0 && completedWaves <= ORDERS_PER_OWNER * OWNERS / WAVE,
        "Bounded wave count must be within the approved workload");
    assertEquals("matching.commands", commits.path("topic").asText());
    final var committed = commits.path("partitions");
    assertTrue(committed.isArray(), "Matching group commits are required");
    assertEquals(OWNERS, physicalEnds.size());
    assertEquals(OWNERS, committed.size());
    final long expectedNext = 1L + (long) completedWaves * WAVE / OWNERS;
    boolean complete = true;
    for (int partition = 0; partition < OWNERS; partition++) {
      final var commit = committed.get(partition);
      assertEquals(partition, commit.path("partition").asInt(-1));
      final long physicalNext = physicalEnds.getOrDefault(partition, -1L);
      final long durableNext = commit.path("committedOffset").asLong(-1);
      assertTrue(physicalNext >= 1 && physicalNext <= expectedNext,
          "Unexpected command append in the isolated bounded FIX workload");
      assertTrue(durableNext >= 0 && durableNext <= physicalNext,
          "Matching durable progress must not exceed the physical command source");
      complete &= physicalNext == expectedNext && durableNext == expectedNext;
    }
    return complete;
  }

  private static void awaitWaveDrained(KubernetesScenarioTarget target,
      KubernetesMatchingEvents events, int completedWaves) throws Exception {
    final var budget = OperationBudget.start(Duration.ofSeconds(30));
    while (true) {
      final String ends = target.client().execute("", budget.remaining(Duration.ofSeconds(10)),
          "exec", "kafka-0", "-c", "kafka", "--",
          "/opt/kafka/bin/kafka-get-offsets.sh", "--bootstrap-server", "kafka:9092",
          "--topic", "matching.commands", "--time", "latest").checked();
      final Map<Integer, Long> physicalEnds =
          KubernetesQueryReplay.parseOffsets(MatchingTopologyProfile.LOCAL_5_400,
              "matching.commands", ends);
      final var committed = events.transport().request("matching-committed-positions", "",
          budget.remaining(Duration.ofSeconds(10)));
      if (waveDrained(completedWaves, physicalEnds, committed)) {
        return;
      }
      Thread.sleep(250);
      budget.remaining();
    }
  }

  private static List<IocReceipt> runBatch(KubernetesBusinessEnvironment.PublicOrder context,
      KubernetesFixCredentials credentials, Path fixState, Path evidence,
      List<Planned> planned, LocalMemoryEvidence memory, KubernetesGatewayAdmissionAudit audit)
      throws Exception {
    final var target = context.target();
    try (var forward = target.client().forward("pod/" + target.gatewayPod(), 5001,
        evidence.resolve("fix-forward.log"));
        var management = target.client().forward("pod/" + target.gatewayPod(), 8080,
            evidence.resolve("gateway-wave-forward.log"));
        var events = new KubernetesMatchingEvents(context, "critical-observer-stress-drain");
        var executor = Executors.newVirtualThreadPerTaskExecutor()) {
      final var environment = new HashMap<>(credentials.clientEnvironment());
      environment.put("SIMPLEMATCH_LIVE_FIX_HOST", "127.0.0.1");
      environment.put("SIMPLEMATCH_LIVE_FIX_PORT", Integer.toString(forward.port()));
      environment.put("SIMPLEMATCH_RETAINED_FIX_STATE_DIR", fixState.toString());
      environment.put("SIMPLEMATCH_RETAINED_FIX_TIMEOUT_SECONDS", "300");
      final var client = new PreparedFixSubmission() {
        @Override
        protected String environmentValue(String name) {
          return environment.get(name);
        }
      };
      final var sent = new CountDownLatch(1);
      final var completedWaves = new AtomicInteger();
      final var batch = executor.submit(() ->
          client.runIocBatch(planned.stream().map(Planned::order).toList(), WAVE, sent, () -> {
            awaitWaveDrained(target, events, completedWaves.incrementAndGet());
            KubernetesGatewayAdmissionAudit.requireAllowedInterwaveTransitions(
                audit.baseline(), audit.snapshot());
            final var admitted = context.admission().reopenAfterDrained(
                management.port(), Duration.ofSeconds(30));
            assertEquals("OPEN", admitted.path("gateState").asText(),
                "Every new bounded FIX wave requires an explicitly healthy Gateway");
            assertTrue(admitted.path("tradingSystemStatus").path("openEligible").asBoolean());
            return null;
          }));
      try {
        final long startDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(90);
        while (!sent.await(1, TimeUnit.SECONDS)) {
          if (batch.isDone()) {
            batch.get();
          }
          assertTrue(System.nanoTime() < startDeadline, "No real IOC wave was sent");
        }
        final long sampleStarted = System.nanoTime();
        memory.sample("stress-inflight");
        final long sampleCompleted = System.nanoTime();
        final var result = batch.get(300, TimeUnit.SECONDS);
        write(evidence.resolve("fix-receipts.json"), result.receipts());
        write(evidence.resolve("workload-timing.json"), Map.of("orders", planned.size(),
            "waveSize", WAVE, "batchElapsedMillis",
            Duration.ofNanos(result.lastReplyNanos() - result.firstWaveNanos()).toMillis(),
            "sampleStartMillis",
            Duration.ofNanos(sampleStarted - result.firstWaveNanos()).toMillis(),
            "sampleEndMillis",
            Duration.ofNanos(sampleCompleted - result.firstWaveNanos()).toMillis()));
        assertTrue(sampleStarted < result.lastReplyNanos()
            && sampleCompleted > result.firstWaveNanos(),
            "No observed overlap between deployment sampling and actual load");
        return result.receipts();
      } finally {
        batch.cancel(true);
      }
    }
  }

  /** The complete PG rows must match the chosen orders, not merely count successful sends. */
  static long[] requireFacts(List<Planned> planned, List<IocReceipt> receipts, JsonNode facts,
      String sha, String route, String day) throws Exception {
    final var byId = planned.stream().collect(Collectors.toMap(
        value -> value.order().clOrdId(), value -> value));
    final var replies = receipts.stream().collect(Collectors.toMap(IocReceipt::clOrdId,
        value -> value));
    assertEquals(byId.keySet(), replies.keySet());
    final var rows = facts.path("rows");
    assertEquals(planned.size(), rows.size());
    for (String count : List.of("admissionCount", "reservationCount", "eventCount",
        "deliveryCount", "persistenceCount", "queryCount")) {
      assertEquals(planned.size(), facts.path(count).asInt(-1), count);
    }
    for (String count : List.of("tradeCount", "fillCount", "restingCount", "quarantineCount")) {
      assertEquals(0, facts.path(count).asInt(-1), count);
    }
    assertTrue(facts.path("limitRestored").asBoolean(false));
    final var seen = new HashSet<String>();
    final var eventIds = new HashSet<String>();
    final var orderIds = new HashSet<String>();
    final var commandIds = new HashSet<String>();
    final var offsets = new HashSet<String>();
    final long[] next = new long[OWNERS];
    final int[] counts = new int[OWNERS];
    for (var row : rows) {
      final String id = row.path("clOrdId").asText();
      assertTrue(seen.add(id));
      final var selected = java.util.Objects.requireNonNull(byId.get(id), "Unexpected order");
      requireOrder(row, selected, replies.get(id), sha, route, day);
      final int partition = selected.partition();
      final long offset = row.path("sourceInputOffset").asLong(-1);
      assertTrue(offset > 0 && offsets.add(partition + ":" + offset));
      assertTrue(eventIds.add(row.path("eventId").asText()));
      assertTrue(orderIds.add(row.path("orderId").asText()));
      assertTrue(commandIds.add(row.path("commandId").asText()));
      next[partition] = Math.max(next[partition], Math.addExact(offset, 1L));
      counts[partition]++;
    }
    assertEquals(byId.keySet(), seen);
    for (int partition = 0; partition < OWNERS; partition++) {
      assertEquals(ORDERS_PER_OWNER, counts[partition]);
      assertEquals(ORDERS_PER_OWNER + 1L, next[partition]);
    }
    return next;
  }

  private static void requireOrder(JsonNode row, Planned selected, IocReceipt reply,
      String sha, String route, String day) throws Exception {
    final var order = selected.order();
    assertEquals(order.accountId().toString(), row.path("accountId").asText());
    assertEquals(order.symbol(), row.path("symbol").asText());
    assertEquals("XTAI", row.path("venueMic").asText());
    assertEquals(selected.partition(), row.path("partition").asInt(-1));
    assertEquals(selected.partition(), row.path("sourcePartition").asInt(-1));
    assertEquals(order.quantity(), row.path("quantity").asLong(-1));
    assertEquals(order.priceUnits(), row.path("priceUnits").asLong(-1));
    assertEquals("SIDE_BUY", row.path("side").asText());
    assertEquals("TIME_IN_FORCE_IOC", row.path("tif").asText());
    assertEquals("ORDER_TYPE_LIMIT", row.path("orderType").asText());
    assertEquals(day, row.path("tradingDay").asText());
    assertEquals(sha, row.path("artifactSha256").asText());
    assertEquals(route, row.path("routeVersion").asText());
    assertEquals("ACCEPTED", row.path("state").asText());
    assertEquals(1, row.path("outboxCount").asInt(-1));
    assertEquals("CANCELLED", row.path("orderStatus").asText());
    assertEquals("CANCELED", row.path("queryStatus").asText());
    assertEquals("RESERVATION_STATUS_RELEASED", row.path("reservationStatus").asText());
    assertEquals(0L, row.path("filled").asLong(-1));
    assertEquals(0L, row.path("remaining").asLong(-1));
    assertEquals(order.quantity(), row.path("leaves").asLong(-1));
    assertEquals(0, new BigDecimal(row.path("reserved").asText()).signum());
    assertEquals(reply.terminalExecId(), row.path("deliveryExecId").asText());
    assertTrue(row.path("sourceOffset").asLong(-1) >= 0);
    assertTrue(row.path("eventId").asText().matches("[0-9a-f]{64}"));
    final String hash = row.path("payloadHash").asText();
    assertTrue(hash.matches("[0-9a-f]{64}"));
    for (String owner : List.of("account", "persistence", "fix", "query")) {
      assertEquals(hash, row.path(owner + "Hash").asText(), owner);
    }
    requireCancelledEvent(row, selected, sha, route, day);
  }

  static void requireCancelledEvent(JsonNode row, Planned selected,
      String sha, String route, String day) throws Exception {
    final var envelope = FinalMatchingEventEnvelope.parse(
        HexFormat.of().parseHex(row.path("rawPayload").asText()));
    assertEquals(row.path("payloadHash").asText(), envelope.payloadSha256Hex());
    assertEquals(row.path("eventId").asText(), envelope.eventIdHex());
    final var event = envelope.event();
    assertEquals("MATCHING_EVENT_TYPE_ORDER_CANCELLED", event.getEventType().name());
    assertTrue(event.hasOrderCancelled());
    assertEquals(row.path("commandId").asText(), event.getSourceCommandId());
    assertEquals(selected.partition(), event.getPartitionId());
    assertEquals(row.path("sourceInputOffset").asLong(), event.getSourceInputOffset());
    assertEquals(0, event.getOutputIndex());
    assertEquals(day + "-regular", event.getTradingSessionId());
    assertEquals(day, event.getArtifactIdentity().getTradingDay());
    assertEquals(sha, event.getArtifactIdentity().getContentSha256());
    assertEquals(route, event.getRoutingAlgorithmVersion());
    final var cancellation = event.getOrderCancelled();
    assertEquals(row.path("orderId").asText(), cancellation.getOrderId());
    assertEquals(selected.order().accountId().toString(), cancellation.getAccountId());
    assertEquals("XTAI", cancellation.getInstrument().getVenueMic());
    assertEquals(selected.order().symbol(), cancellation.getInstrument().getSymbol());
    assertEquals("SIDE_BUY", cancellation.getSide().name());
    assertEquals(selected.order().quantity(), cancellation.getLeavesQuantityShares());
    assertEquals("CANCELLATION_REASON_IOC_REMAINDER", cancellation.getReason().name());
  }

  private static String stressSql() throws Exception {
    final var resource = KubernetesFiveOwnerStress.class
        .getResourceAsStream("/resting-buy/five-owner-stress.sql");
    try (var input = java.util.Objects.requireNonNull(resource)) {
      return new String(input.readAllBytes(), StandardCharsets.UTF_8);
    }
  }

  private static void write(Path path, Object value) throws Exception {
    Files.write(path, new ObjectMapper().writeValueAsBytes(value), StandardOpenOption.CREATE_NEW,
        StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
  }
}
