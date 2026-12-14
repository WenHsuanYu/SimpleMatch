package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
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
import java.io.IOException;
import java.time.Duration;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class KubernetesFiveOwnerStressTest {
  @Test
  void eachWaveRequiresTheExactFiveBrokerEndsAndDurableMatchingCommits()
      throws Exception {
    final var mapper = new ObjectMapper();
    final Map<Integer, Long> physicalEnds = new HashMap<>(Map.of(
        0, 6L, 1, 6L, 2, 6L, 3, 6L, 4, 6L));
    final var commits = mapper.readTree(
        """
        {"topic":"matching.commands","partitions":[
          {"partition":0,"committedOffset":6},{"partition":1,"committedOffset":6},
          {"partition":2,"committedOffset":6},{"partition":3,"committedOffset":6},
          {"partition":4,"committedOffset":6}]}
        """);
    assertTrue(KubernetesFiveOwnerStress.waveDrained(1, physicalEnds, commits));
    ((ObjectNode) commits.at("/partitions/0")).put("committedOffset", 5);
    assertFalse(KubernetesFiveOwnerStress.waveDrained(1, physicalEnds, commits));
    ((ObjectNode) commits.at("/partitions/0")).put("committedOffset", 6);
    physicalEnds.put(0, 7L);
    assertThrows(AssertionError.class,
        () -> KubernetesFiveOwnerStress.waveDrained(1, physicalEnds, commits));
    physicalEnds.put(0, 6L);
    physicalEnds.remove(4);
    assertThrows(AssertionError.class,
        () -> KubernetesFiveOwnerStress.waveDrained(1, physicalEnds, commits));
    physicalEnds.put(4, 6L);
    assertThrows(AssertionError.class,
        () -> KubernetesFiveOwnerStress.waveDrained(0, physicalEnds, commits));
  }

  @Test
  void finalWaveRejectsAnAppendBeyondTheApprovedWorkload() throws Exception {
    final var commits = new ObjectMapper().readTree(
        """
        {"topic":"matching.commands","partitions":[
          {"partition":0,"committedOffset":11},{"partition":1,"committedOffset":11},
          {"partition":2,"committedOffset":11},{"partition":3,"committedOffset":11},
          {"partition":4,"committedOffset":11}]}
        """);
    assertTrue(KubernetesFiveOwnerStress.waveDrained(2,
        Map.of(0, 11L, 1, 11L, 2, 11L, 3, 11L, 4, 11L), commits));
    assertThrows(AssertionError.class, () -> KubernetesFiveOwnerStress.waveDrained(2,
        Map.of(0, 11L, 1, 11L, 2, 12L, 3, 11L, 4, 11L), commits));
    assertThrows(AssertionError.class, () -> KubernetesFiveOwnerStress.waveDrained(3,
        Map.of(0, 11L, 1, 11L, 2, 11L, 3, 11L, 4, 11L), commits));
  }

  @Test
  void waveWaitsForStablePositionsWithinItsOriginalBudget() throws Exception {
    final var calls = new AtomicInteger();
    KubernetesFiveOwnerStress.awaitWaveDrained(OperationBudget.start(Duration.ofSeconds(3)),
        budget -> {
          if (calls.incrementAndGet() == 1) {
            throw new KubernetesMatchingObserverTransport.StablePositionsUnavailable();
          }
          return true;
        });
    assertEquals(2, calls.get());
    final var unavailable = new KubernetesMatchingObserverTransport.StablePositionsUnavailable();
    final var expired = assertThrows(TimeoutException.class, () ->
        KubernetesFiveOwnerStress.awaitWaveDrained(OperationBudget.start(Duration.ofMillis(100)),
            budget -> {
              throw unavailable;
            }));
    assertEquals(1, expired.getSuppressed().length);
    assertSame(unavailable, expired.getSuppressed()[0]);
    final var fatal = new IOException("Unrelated observation failure");
    assertSame(fatal, assertThrows(IOException.class, () ->
        KubernetesFiveOwnerStress.awaitWaveDrained(OperationBudget.start(Duration.ofSeconds(3)),
            budget -> {
              throw fatal;
            })));
    final var cleanupFailure = new KubernetesMatchingObserverTransport.StablePositionsUnavailable();
    cleanupFailure.addSuppressed(new IOException("Port-forward cleanup failed"));
    assertSame(cleanupFailure, assertThrows(IOException.class, () ->
        KubernetesFiveOwnerStress.awaitWaveDrained(OperationBudget.start(Duration.ofSeconds(3)),
            budget -> {
              throw cleanupFailure;
            })));
  }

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
