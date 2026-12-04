package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.simplematch.contracts.account.v2.AccountLifecycleEvent;
import com.simplematch.marketreference.MatchingTopologyProfile;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/** Rejects false catch-up from a broker position lacking the exact durable Account event. */
class KubernetesPausedAccountCatchupTest {
  private final ObjectMapper json = new ObjectMapper();

  @Test
  void publishedFixturePayloadCanBeVerifiedWithoutParsingJobLogs() {
    final var seed = new KubernetesPausedAccountPublisher.Seed(
        "12345678-1234-1234-1234-123456789012",
        "87654321-4321-4321-4321-210987654321", 0, 3000, 1700000000000L);
    final byte[] payload = KubernetesPausedAccountPublisher.payload(seed);
    assertArrayEquals(payload, KubernetesPausedAccountPublisher.payload(seed),
        "Publishing the same fixture must produce identical broker payload bytes");
    final var event = org.junit.jupiter.api.Assertions.assertDoesNotThrow(
        () -> AccountLifecycleEvent.parseFrom(payload));
    assertEquals(seed.accountId(), event.getAccountId());
    assertEquals(seed.eventId(), event.getMetadata().getEventId());
    assertEquals(seed.createdAtUnixMs(), event.getMetadata().getCreatedAtUnixMs());
    assertEquals(seed.reservedNotionalUnits(), event.getReservedNotional().getUnits());
  }

  @Test
  void emittedPausedPublisherJobHasExplicitBoundedMemoryEnvelope() {
    final var job = KubernetesPausedAccountCatchup.publisherJob(
        "query-paused-account-events-v2", "local-test-image");
    final var container = job.at("/spec/template/spec/containers/0");
    assertEquals("128Mi", container.at("/resources/requests/memory").asText());
    assertEquals("512Mi", container.at("/resources/limits/memory").asText());
    assertEquals("local-test-image", container.path("image").asText());
    assertEquals("query-paused-account-events-v2",
        job.at("/metadata/name").asText());
    assertEquals("Never", job.at("/spec/template/spec/restartPolicy").asText());
    assertEquals(1, job.at("/spec/template/spec/containers").size());
  }

  @Test
  void accountKafkaBoundaryUsesIndependentLocalAndStandardPartitionSets() {
    for (var profile : MatchingTopologyProfile.values()) {
      final String rows = IntStream.range(0, profile.partitionCount())
          .mapToObj(partition -> "account.lifecycle:" + partition + ":" + (partition + 1))
          .collect(Collectors.joining("\n"));
      assertEquals(profile.partitionCount(),
          KubernetesPausedAccountCatchup.parseEndOffsets(rows, profile).size());
      assertThrows(AssertionError.class,
          () -> KubernetesPausedAccountCatchup.parseEndOffsets(
              rows.substring(0, rows.lastIndexOf('\n')), profile));
      assertThrows(IllegalStateException.class,
          () -> KubernetesPausedAccountCatchup.parseEndOffsets(
              rows + "\naccount.lifecycle:" + profile.partitionCount() + ":0", profile));
      assertThrows(IllegalStateException.class,
          () -> KubernetesPausedAccountCatchup.parseEndOffsets(
              rows + "\naccount.lifecycle:0:999", profile));
    }
  }

  @Test
  void requiresReceiptInboxCheckpointAndAccountViewToAgree() throws Exception {
    final var seed = new KubernetesPausedAccountPublisher.Seed(
        UUID.randomUUID().toString(), UUID.randomUUID().toString(), 0, 3000,
        1700000000000L);
    final String payloadHash = KubernetesPausedAccountCatchup.payloadHash(seed);
    final var checkpoints =
        json.readTree(
            """
            [{"partition":0,"offset":5,"state":"READY"}]
            """);
    final var observed = json.valueToTree(Map.of(
        "inbox", List.of(Map.of("eventId", seed.eventId(), "topic", "account.lifecycle",
            "partition", 0, "offset", 5, "payloadSha256", payloadHash)),
        "accounts", List.of(Map.of("accountId", seed.accountId(),
            "eventId", seed.eventId(), "state", "ACCOUNT_LIFECYCLE_STATE_RESERVED",
            "notional", 3000))));
    assertTrue(KubernetesPausedAccountCatchup.caughtUp(
        checkpoints, observed, Map.of(0, 5L), Map.of(0, 6L), List.of(seed)));
    assertFalse(KubernetesPausedAccountCatchup.caughtUp(
        checkpoints, observed, Map.of(0, 5L), Map.of(0, 7L), List.of(seed)));
    final var ahead =
        json.readTree(
            """
            [{"partition":0,"offset":6,"state":"READY"}]
            """);
    assertFalse(KubernetesPausedAccountCatchup.caughtUp(
        ahead, observed, Map.of(0, 5L), Map.of(0, 6L), List.of(seed)));
    assertFalse(KubernetesPausedAccountCatchup.caughtUp(
        ahead, observed, Map.of(0, 5L), Map.of(0, 7L), List.of(seed)),
        "an unrelated extra Kafka append must not substitute for the publisher ACK offset");
    final var wrongEvent = observed.deepCopy();
    ((ObjectNode) wrongEvent.at("/inbox/0"))
        .put("payloadSha256", "b".repeat(64));
    assertFalse(KubernetesPausedAccountCatchup.caughtUp(
        checkpoints, wrongEvent, Map.of(0, 5L), Map.of(0, 6L), List.of(seed)));
    final var wrongAccount = observed.deepCopy();
    ((ObjectNode) wrongAccount.at("/accounts/0"))
        .put("eventId", UUID.randomUUID().toString());
    assertFalse(KubernetesPausedAccountCatchup.caughtUp(
        checkpoints, wrongAccount, Map.of(0, 5L), Map.of(0, 6L), List.of(seed)));
  }

  @Test
  void publisherRequiresCanonicalDistinctAccountEventsAndBuildsConsumableProtobuf()
      throws Exception {
    final String account = UUID.randomUUID().toString();
    final String event = UUID.randomUUID().toString();
    final var fixture = json.valueToTree(Map.of("seeds", List.of(
        Map.of("accountId", account, "eventId", event, "partition", 0,
            "reservedNotionalUnits", 3000, "createdAtUnixMs", 1700000000000L),
        Map.of("accountId", UUID.randomUUID().toString(),
            "eventId", UUID.randomUUID().toString(), "partition", 1,
            "reservedNotionalUnits", 4000, "createdAtUnixMs", 1700000000000L))));
    final var seeds = KubernetesPausedAccountPublisher.seeds(fixture);
    assertEquals(2, seeds.size());
    final String deployedFixture = json.writeValueAsString(Map.of("seeds", seeds));
    assertEquals(seeds, KubernetesPausedAccountPublisher.seeds(json.readTree(deployedFixture)));
    final var message = AccountLifecycleEvent.parseFrom(
        KubernetesPausedAccountPublisher.payload(seeds.getFirst()));
    assertEquals(account, message.getAccountId());
    assertEquals(event, message.getMetadata().getEventId());
    assertEquals(3000, message.getReservedNotional().getUnits());
    ((ObjectNode) fixture.at("/seeds/1"))
        .put("accountId", account);
    assertThrows(IllegalArgumentException.class,
        () -> KubernetesPausedAccountPublisher.seeds(fixture));
  }
}
