package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.simplematch.contracts.account.v2.AccountLifecycleEvent;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/** Observes real policy effects after normal, run-owned Query replacement. */
final class KubernetesQueryPolicyReplacement {
  private static final String WORKLOAD = "query-service";
  private static final String SECRET = "query-service-secrets";
  private final KubernetesBusinessEnvironment.PublicOrder context;
  private final KubernetesScenarioTarget target;
  private final ObjectMapper json = new ObjectMapper();
  private final Path evidence;

  KubernetesQueryPolicyReplacement(KubernetesBusinessEnvironment.PublicOrder context)
      throws Exception {
    this.context = context;
    target = context.target();
    evidence = Files.createDirectory(target.run().evidence().resolve("query-policy"));
  }

  void verify(UUID buyer, UUID seller, UUID order, String venue, String symbol) throws Exception {
    assertFalse(buyer.equals(seller), "policy transitions need two real Accounts");
    final var expected = sourceNotional(buyer, seller);
    final var credentials = context.queryCredentials();
    final var retired = new ArrayList<String>();
    var tokens = credentials.tokens();
    for (int version : List.of(1, 2, 3)) {
      if (version != 1) {
        retired.addAll(tokens.values());
        final var generation = credentials.replacement(version);
        tokens = generation.tokens();
        assertTrue(Collections.disjoint(retired, tokens.values()),
            "Query policy reused a retired credential");
        replace(generation);
      }
      observe(version, tokens, retired, buyer, seller, order, venue, symbol, expected);
    }
  }

  private Map<UUID, Long> sourceNotional(UUID buyer, UUID seller) throws Exception {
    // Derive expected HTTP values from the Account Authority event, not the Query value.
    final JsonNode rows = json.readTree(new KubernetesPostgres(target).execute(
        """
        SELECT COALESCE(json_agg(json_build_object(
          'accountId', q.account_id::text, 'sourceEventId', q.source_event_id,
          'payloadHex', encode(o.payload, 'hex')) ORDER BY q.account_id), '[]'::json)::text
        FROM query_service.account_summary_read_model q
        JOIN account_service.outbox o ON o.event_id::text = q.source_event_id
          AND o.topic = 'account.lifecycle' AND o.message_key = q.account_id::text
        WHERE q.account_id IN (:'x'::uuid, :'y'::uuid);
        """, Map.of("x", buyer.toString(), "y", seller.toString())));
    assertEquals(2, rows.size(), "both real Accounts must resolve to Authority events");
    final var result = new HashMap<UUID, Long>();
    for (var row : rows) {
      final UUID account = UUID.fromString(row.path("accountId").asText());
      result.put(account, authoritativeReservedNotional(row, account.toString()));
    }
    assertEquals(Set.of(buyer, seller), result.keySet());
    return Map.copyOf(result);
  }

  /** Derives the HTTP oracle from authoritative Account protobuf bytes. */
  static long authoritativeReservedNotional(JsonNode row, String expectedAccount) throws Exception {
    final String eventId = row.path("sourceEventId").asText();
    assertFalse(eventId.isBlank(), "Query Account summary lost its source event ID");
    final var event = AccountLifecycleEvent.parseFrom(
        HexFormat.of().parseHex(row.path("payloadHex").asText()));
    assertEquals(eventId, event.getMetadata().getEventId());
    assertEquals("account-service", event.getMetadata().getSourceService());
    assertEquals(expectedAccount, event.getAccountId());
    final long units = event.getReservedNotional().getUnits();
    assertTrue(units >= 0, "negative authoritative Account reservation");
    return units;
  }

  private void replace(KubernetesQueryCredentials.Generation generation) throws Exception {
    requireNamespace();
    target.client().run("", "scale", "deployment/" + WORKLOAD, "--replicas=0");
    target.awaitNoPods(WORKLOAD);
    final String image = target.replacements().get("simplematch/" + WORKLOAD + ":local");
    assertFalse(image == null || image.isBlank(), "run has no Query image");
    final var catchup = new KubernetesPausedAccountCatchup(context, image, generation.version());
    catchup.publishWhileStopped();

    requireNamespace();
    target.client().run("", "delete", "secret", SECRET, "--wait=true");
    target.create(KubernetesDocuments.data("Secret", SECRET, generation.secret()));
    final OperationBudget budget = OperationBudget.start(Duration.ofMinutes(2));
    target.client().run("", "scale", "deployment/" + WORKLOAD, "--replicas=1");
    target.client().execute("", budget.remaining(Duration.ofSeconds(115)),
        "rollout", "status", "deployment/" + WORKLOAD, "--timeout=110s").checked();
    catchup.verifyCatchup(budget);
  }

  private void observe(int version, Map<String, String> tokens, List<String> retired,
      UUID buyer, UUID seller, UUID order, String venue, String symbol,
      Map<UUID, Long> expected) throws Exception {
    assertEquals(Set.of("client-a", "client-b", "client-c", "client-d", "operations"),
        tokens.keySet());
    assertEquals(5, Set.copyOf(tokens.values()).size());
    final var observations = new ArrayList<Map<String, Object>>();
    final String orderPath = "/api/v1/orders/" + order;
    final String marketPath = "/api/v1/market-reference/" + context.settings().day()
        + "/" + venue + "/" + symbol;
    // Native port-forward selects a serving Pod for the one-replica Deployment.
    // No secret/annotation readback or second custom rollout verifier is needed.
    try (var forward = target.client().forward("deployment/" + WORKLOAD, 8086,
        evidence.resolve("v" + version + "-forward.log"));
        var http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build()) {
      final int port = forward.port();
      account(http, port, version, "client-c", tokens, buyer, expected.get(buyer), 200,
          observations);
      account(http, port, version, "client-c", tokens, seller, expected.get(seller),
          version == 1 ? 200 : 404, observations);
      account(http, port, version, "client-b", tokens, seller, expected.get(seller), 200,
          observations);
      final var orderData = check(http, port, version, "client-a", tokens.get("client-a"),
          orderPath, 200, observations).path("data");
      assertEquals(order.toString(), orderData.path("orderId").asText());
      assertEquals(buyer.toString(), orderData.path("accountId").asText());
      assertEquals("CANCELED", orderData.path("state").asText());
      final var market = check(http, port, version, "client-d", tokens.get("client-d"),
          marketPath, version == 3 ? 401 : 200, observations).path("data");
      if (version != 3) {
        assertEquals(context.settings().day().toString(), market.path("tradingDay").asText());
        assertEquals(venue, market.path("venueMic").asText());
        assertEquals(symbol, market.path("symbol").asText());
        assertEquals(context.input().artifact().identity().value(),
            market.path("artifactId").asText());
      }
      final var freshness = check(http, port, version, "operations", tokens.get("operations"),
          "/api/v1/freshness", 200, observations).path("partitions");
      assertTrue(freshness.isArray() && !freshness.isEmpty());
      int index = 0;
      for (String token : retired) {
        check(http, port, version, "retired-" + ++index, token, orderPath, 401, observations);
      }
    } finally {
      // Record only effective status/identity labels, never raw tokens or response bodies.
      Files.write(evidence.resolve("v" + version + "-policy-witness.json"),
          json.writeValueAsBytes(Map.of("policyVersion", version, "observations", observations,
              "authorityReservedNotional", expected)));
    }
  }

  private void account(HttpClient http, int port, int version, String alias,
      Map<String, String> tokens, UUID account, long notional, int status,
      List<Map<String, Object>> observations) throws Exception {
    final var data = check(http, port, version, alias, tokens.get(alias),
        "/api/v1/accounts/" + account + "/summary", status, observations).path("data");
    if (status == 200) {
      assertEquals(account.toString(), data.path("accountId").asText());
      assertEquals(notional, data.path("reservedNotionalUnits").asLong(-1));
    }
  }

  private JsonNode check(HttpClient http, int port, int version, String alias, String token,
      String path, int status, List<Map<String, Object>> observations) throws Exception {
    final var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
        .header("Authorization", "Bearer " + token).timeout(Duration.ofSeconds(15)).GET().build();
    final var response = http.send(request, HttpResponse.BodyHandlers.ofString());
    assertEquals(status, response.statusCode(), "effective policy: " + alias + " " + path);
    if (status != 401) {
      assertEquals(Integer.toString(version), response.headers()
          .firstValue("X-SimpleMatch-Query-Policy-Version").orElse(""));
    }
    observations.add(Map.of("principal", alias, "path", path, "status", status));
    if (status != 200) {
      assertTrue(response.body().isEmpty(), "denied resource disclosed a response body");
      return json.createObjectNode();
    }
    return json.readTree(response.body());
  }

  private void requireNamespace() throws Exception {
    final var namespace =
        target.client().read("get", "namespace", target.namespace(), "-o", "json");
    assertEquals(target.namespaceUid(), namespace.path("metadata").path("uid").asText());
    assertEquals(target.run().runId(), namespace.path("metadata").path("labels")
        .path(OwnedNamespace.OWNER_LABEL).asText());
    final var deployment = target.client().read("get", "deployment", WORKLOAD, "-o", "json");
    assertEquals(target.run().runId(), deployment.path("metadata").path("labels")
        .path(OwnedNamespace.OWNER_LABEL).asText());
  }
}
