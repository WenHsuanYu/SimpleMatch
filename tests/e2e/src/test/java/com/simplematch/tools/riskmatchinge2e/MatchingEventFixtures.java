package com.simplematch.tools.riskmatchinge2e;

import com.google.protobuf.ByteString;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventKey;
import com.simplematch.proto.v1.ArtifactIdentity;
import com.simplematch.proto.v1.CancellationReason;
import com.simplematch.proto.v1.Side;
import com.simplematch.proto.v1.VenueInstrument;
import com.simplematch.proto.v1.matching.MatchingEvent;
import com.simplematch.proto.v1.matching.MatchingEventType;
import com.simplematch.proto.v1.matching.OrderTerminal;
import java.util.UUID;

final class MatchingEventFixtures {
  private MatchingEventFixtures() {}

  static MatchingEvent cancelledEvent(
      String tradingSessionId, int partition, UUID commandId, String orderId) {
    final String artifactSha256 = "a".repeat(64);
    return MatchingEvent.newBuilder()
        .setSchemaVersion(1)
        .setEventId(
            ByteString.copyFrom(
                MatchingEventKey.encode(commandId, 0)))
        .setTradingSessionId(tradingSessionId)
        .setPartitionId(partition)
        .setSourceCommandId(commandId.toString())
        .setSourceInputOffset(10)
        .setOutputIndex(0)
        .setArtifactIdentity(
            ArtifactIdentity.newBuilder()
                .setTradingDay("2026-08-27")
                .setContentSha256(artifactSha256))
        .setRoutingAlgorithmVersion("stable-least-loaded-v1")
        .setEventType(MatchingEventType.MATCHING_EVENT_TYPE_ORDER_CANCELLED)
        .setOrderCancelled(
            OrderTerminal.newBuilder()
                .setOrderId(orderId)
                .setAccountId("0198a000-0000-7000-8000-000000000005")
                .setInstrument(
                    VenueInstrument.newBuilder()
                        .setVenueMic("XTAI")
                        .setSymbol("1101"))
                .setSide(Side.SIDE_BUY)
                .setLeavesQuantityShares(1000)
                .setReason(
                    CancellationReason.CANCELLATION_REASON_USER_REQUEST))
        .build();
  }
}
