package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.ByteString;
import com.simplematch.contracts.common.v2.Side;
import com.simplematch.contracts.common.v2.VenueInstrument;
import com.simplematch.contracts.matching.runtime.v1.ArtifactIdentity;
import com.simplematch.contracts.matching.runtime.v1.CancellationReason;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.MatchingEvent;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventIdentityV1;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventType;
import com.simplematch.contracts.matching.runtime.v1.OrderTerminal;
import com.simplematch.quickfixgateway.fix.PreparedFixSubmission.IocOrder;
import java.util.HexFormat;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class KubernetesFiveOwnerStressTest {
  @Test
  void matchingHashesCannotCertifyTheWrongInstrument() throws Exception {
    final String day = "2026-08-17";
    final String route = "stable-least-loaded-v1";
    final String sha = "ab".repeat(32);
    final UUID account = UUID.randomUUID();
    final UUID command = UUID.randomUUID();
    final UUID orderId = UUID.randomUUID();
    final var selected = new KubernetesFiveOwnerStress.Planned(
        0, new IocOrder("stress", account, "2330", 1000L, 10000L));
    final var event = MatchingEvent.newBuilder()
        .setSchemaVersion(1).setIdentityVersion(1)
        .setEventId(ByteString.copyFrom(
            MatchingEventIdentityV1.eventId(day + "-regular", 0, command, 0)))
        .setTradingSessionId(day + "-regular").setSourceCommandId(command.toString())
        .setSourceInputOffset(1L).setRoutingAlgorithmVersion(route)
        .setArtifactIdentity(ArtifactIdentity.newBuilder().setTradingDay(day).setContentSha256(sha))
        .setEventType(MatchingEventType.MATCHING_EVENT_TYPE_ORDER_CANCELLED)
        .setOrderCancelled(OrderTerminal.newBuilder().setOrderId(orderId.toString())
            .setAccountId(account.toString()).setSide(Side.SIDE_BUY)
            .setInstrument(VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2330"))
            .setLeavesQuantityShares(1000L)
            .setReason(CancellationReason.CANCELLATION_REASON_IOC_REMAINDER));
    final var row = new ObjectMapper().createObjectNode()
        .put("commandId", command.toString()).put("orderId", orderId.toString())
        .put("sourceInputOffset", 1L);
    for (String symbol : java.util.List.of("2330", "2317")) {
      event.getOrderCancelledBuilder().getInstrumentBuilder().setSymbol(symbol);
      final byte[] bytes = event.build().toByteArray();
      final var envelope = FinalMatchingEventEnvelope.parse(bytes);
      row.put("rawPayload", HexFormat.of().formatHex(bytes));
      row.put("eventId", envelope.eventIdHex()).put("payloadHash", envelope.payloadSha256Hex());
      if ("2330".equals(symbol)) {
        KubernetesFiveOwnerStress.requireCancelledEvent(row, selected, sha, route, day);
      } else {
        assertThrows(AssertionError.class, () ->
            KubernetesFiveOwnerStress.requireCancelledEvent(row, selected, sha, route, day));
      }
    }
  }
}
