package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** Rejects false catch-up from a broker position lacking the exact durable Account event. */
class KubernetesPausedAccountCatchupTest {
  private final ObjectMapper json = new ObjectMapper();

  @Test
  void requiresReceiptInboxCheckpointAndAccountViewToAgree() throws Exception {
    final var seed = new KubernetesPausedAccountPublisher.Seed(
        UUID.randomUUID().toString(), UUID.randomUUID().toString(), 0, 3000,
        1700000000000L);
    final var checkpoints =
        json.readTree(
            """
            [{"partition":0,"offset":5,"state":"READY"}]
            """);
    final var observed = json.valueToTree(Map.of(
        "inbox", List.of(Map.of("eventId", seed.eventId(), "topic", "account.lifecycle",
            "partition", 0, "offset", 5)),
        "accounts", List.of(Map.of("accountId", seed.accountId(),
            "eventId", seed.eventId(), "state", "ACCOUNT_LIFECYCLE_STATE_RESERVED",
            "notional", 3000))));
    assertTrue(KubernetesPausedAccountCatchup.caughtUp(
        checkpoints, observed, Map.of(0, 5L), Map.of(0, 6L), List.of(seed)));
    final var ahead =
        json.readTree(
            """
            [{"partition":0,"offset":6,"state":"READY"}]
            """);
    assertFalse(KubernetesPausedAccountCatchup.caughtUp(
        ahead, observed, Map.of(0, 5L), Map.of(0, 6L), List.of(seed)));
    final var wrongEvent = observed.deepCopy();
    ((ObjectNode) wrongEvent.at("/inbox/0"))
        .put("offset", 4);
    assertFalse(KubernetesPausedAccountCatchup.caughtUp(
        checkpoints, wrongEvent, Map.of(0, 5L), Map.of(0, 6L), List.of(seed)));
    final var wrongAccount = observed.deepCopy();
    ((ObjectNode) wrongAccount.at("/accounts/0"))
        .put("eventId", UUID.randomUUID().toString());
    assertFalse(KubernetesPausedAccountCatchup.caughtUp(
        checkpoints, wrongAccount, Map.of(0, 5L), Map.of(0, 6L), List.of(seed)));
  }
}
