package com.simplematch.contracts.matching.runtime.v1;

import com.google.protobuf.ByteString;
import com.simplematch.proto.v1.ArtifactIdentity;
import com.simplematch.proto.v1.CancellationReason;
import com.simplematch.proto.v1.Side;
import com.simplematch.proto.v1.VenueInstrument;
import com.simplematch.proto.v1.matching.MatchingEvent;
import com.simplematch.proto.v1.matching.MatchingEventType;
import com.simplematch.proto.v1.matching.OrderRested;
import com.simplematch.proto.v1.matching.OrderTerminal;
import com.simplematch.proto.v1.matching.TradeExecuted;
import com.simplematch.proto.v1.matching.TradeLeg;
import com.simplematch.proto.v1.matching.TradeLegState;
import java.util.List;
import java.util.UUID;

/** Deterministic MatchingEvent fixtures shared by contract and consumer tests. */
public final class MatchingEventFixtures {
  /** Authoritative UTC millisecond execution time for the default trade fixture. */
  public static final long TRADE_EXECUTED_AT_UNIX_MS = 1_786_410_000_123L;

  private static final String SESSION = "2026-08-11-regular";
  private static final String ALGORITHM = "stable-least-loaded-v1";
  private static final String ACCOUNT_ID = "0198a001-0000-7000-8000-0000000000aa";
  private static final VenueInstrument INSTRUMENT =
      VenueInstrument.newBuilder().setSymbol("2330").setVenueMic("XTAI").build();
  private static final ArtifactIdentity ARTIFACT =
      ArtifactIdentity.newBuilder()
          .setTradingDay("2026-08-11")
          .setContentSha256(
              "559b20a59b27576d983eb1b45737f9714c9a3b21f44c2bfb119cf0190f12a2e2")
          .build();

  private MatchingEventFixtures() {}

  /** Returns a deterministic ORDER_RESTED fixture event. */
  public static MatchingEvent orderRested() {
    return baseEvent("0198a001-0000-7000-8000-000000000001", 41,
            MatchingEventType.MATCHING_EVENT_TYPE_ORDER_RESTED)
        .setOrderRested(
            OrderRested.newBuilder()
                .setOrderId("0198a001-0000-7000-8000-000000000011")
                .setAccountId(ACCOUNT_ID)
                .setInstrument(INSTRUMENT)
                .setSide(Side.SIDE_SELL)
                .setLeavesQuantityShares(100)
                .setRestingPriceUnits(1_000_000))
        .build();
  }

  /** Returns a deterministic TRADE_EXECUTED fixture event. */
  public static MatchingEvent tradeExecuted() {
    final String commandId = "0198a001-0000-7000-8000-000000000002";
    return baseEvent(commandId, 42, MatchingEventType.MATCHING_EVENT_TYPE_TRADE_EXECUTED)
        .setTradeExecuted(
            TradeExecuted.newBuilder()
                .setInstrument(INSTRUMENT)
                .setMaker(
                    TradeLeg.newBuilder()
                        .setOrderId("0198a001-0000-7000-8000-000000000011")
                        .setAccountId(ACCOUNT_ID)
                        .setSide(Side.SIDE_SELL)
                        .setCumulativeQuantityShares(100)
                        .setAveragePriceUnits(1_000_000)
                        .setResultingState(TradeLegState.TRADE_LEG_STATE_FILLED))
                .setTaker(
                    TradeLeg.newBuilder()
                        .setOrderId("0198a001-0000-7000-8000-000000000012")
                        .setAccountId(ACCOUNT_ID)
                        .setSide(Side.SIDE_BUY)
                        .setCumulativeQuantityShares(100)
                        .setAveragePriceUnits(1_000_000)
                        .setResultingState(TradeLegState.TRADE_LEG_STATE_FILLED))
                .setAggressorSide(Side.SIDE_BUY)
                .setQuantityShares(100)
                .setPriceUnits(1_000_000)
                .setExecutedAtUnixMs(TRADE_EXECUTED_AT_UNIX_MS))
        .build();
  }

  /** Returns a deterministic ORDER_CANCELLED fixture event. */
  public static MatchingEvent orderCancelled() {
    return baseEvent("0198a001-0000-7000-8000-000000000003", 43,
            MatchingEventType.MATCHING_EVENT_TYPE_ORDER_CANCELLED)
        .setOrderCancelled(
            OrderTerminal.newBuilder()
                .setOrderId("0198a001-0000-7000-8000-000000000011")
                .setAccountId(ACCOUNT_ID)
                .setInstrument(INSTRUMENT)
                .setSide(Side.SIDE_SELL)
                .setLeavesQuantityShares(100)
                .setReason(CancellationReason.CANCELLATION_REASON_USER_REQUEST))
        .build();
  }

  /** Returns a deterministic ORDER_EXPIRED fixture event. */
  public static MatchingEvent orderExpired() {
    return baseEvent("0198a001-0000-7000-8000-000000000005", 45,
            MatchingEventType.MATCHING_EVENT_TYPE_ORDER_EXPIRED)
        .setOrderExpired(
            OrderTerminal.newBuilder()
                .setOrderId("0198a001-0000-7000-8000-000000000014")
                .setAccountId(ACCOUNT_ID)
                .setInstrument(INSTRUMENT)
                .setSide(Side.SIDE_BUY)
                .setLeavesQuantityShares(100)
                .setReason(CancellationReason.CANCELLATION_REASON_SESSION_EXPIRED))
        .build();
  }

  /** Returns all deterministic final matching fixture events. */
  public static List<MatchingEvent> allFinalEvents() {
    return List.of(orderRested(), tradeExecuted(), orderCancelled(), orderExpired());
  }

  private static MatchingEvent.Builder baseEvent(
      String commandId, long sourceInputOffset, MatchingEventType type) {
    final byte[] eventId = MatchingEventKey.encode(UUID.fromString(commandId), 0);
    return MatchingEvent.newBuilder()
        .setSchemaVersion(1)
        .setEventId(ByteString.copyFrom(eventId))
        .setTradingSessionId(SESSION)
        .setPartitionId(0)
        .setSourceCommandId(commandId)
        .setSourceInputOffset(sourceInputOffset)
        .setOutputIndex(0)
        .setArtifactIdentity(ARTIFACT)
        .setRoutingAlgorithmVersion(ALGORITHM)
        .setEventType(type);
  }
}
