package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.simplematch.contracts.account.v2.AccountLifecycleEvent;
import com.simplematch.contracts.common.v2.EventMetadata;
import com.simplematch.contracts.common.v2.TwdNotional;
import java.util.HexFormat;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** Rejects incorrect Account authority identity in the HTTP oracle. */
class KubernetesQueryPolicyReplacementTest {
  private final ObjectMapper json = new ObjectMapper();

  @Test
  void accountMoneyOracleUsesAuthorityOutboxPayloadRatherThanQueryProjection()
      throws Exception {
    final String account = UUID.randomUUID().toString();
    final String eventId = UUID.randomUUID().toString();
    final String reservationId = UUID.randomUUID().toString();
    final var event = AccountLifecycleEvent.newBuilder()
        .setMetadata(EventMetadata.newBuilder().setSchemaVersion("v2")
            .setSourceService("account-service").setEventId(eventId))
        .setAccountId(account)
        .setReservationId(reservationId)
        .setReservedNotional(TwdNotional.newBuilder().setUnits(4300))
        .build();
    final var row = json.createObjectNode()
        .put("accountId", account)
        .put("sourceEventId", eventId)
        .put("payloadHex", HexFormat.of().formatHex(event.toByteArray()));
    assertEquals(4300, KubernetesQueryPolicyReplacement.authoritativeReservedNotional(
        row, account));

    row.put("sourceEventId", UUID.randomUUID().toString());
    assertThrows(AssertionError.class, () ->
        KubernetesQueryPolicyReplacement.authoritativeReservedNotional(row, account));
    row.put("sourceEventId", eventId);
    assertThrows(AssertionError.class, () ->
        KubernetesQueryPolicyReplacement.authoritativeReservedNotional(
            row, UUID.randomUUID().toString()));
  }

}
