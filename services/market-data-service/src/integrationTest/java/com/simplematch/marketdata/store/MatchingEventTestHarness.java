package com.simplematch.marketdata.store;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventKey;
import com.simplematch.marketdata.store.JdbcSourceLedger.Generation;
import com.simplematch.proto.v1.ArtifactIdentity;
import com.simplematch.proto.v1.Side;
import com.simplematch.proto.v1.VenueInstrument;
import com.simplematch.proto.v1.matching.MatchingEvent;
import com.simplematch.proto.v1.matching.MatchingEventType;
import com.simplematch.proto.v1.matching.OrderRested;
import com.simplematch.proto.v1.matching.TradeExecuted;
import com.simplematch.proto.v1.matching.TradeLeg;
import com.simplematch.proto.v1.matching.TradeLegState;
import java.sql.Connection;
import java.util.Optional;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;

/** Shared integration-test harness for building and committing valid Matching events. */
final class MatchingEventTestHarness {
  private final Generation generation;
  private final BookProjectionService projection;
  private final String makerAccountId = UUID.randomUUID().toString();
  private long nextOffset;

  MatchingEventTestHarness(Generation generation, BookProjectionService projection) {
    this(generation, projection, 0L);
  }

  MatchingEventTestHarness(
      Generation generation, BookProjectionService projection, long startOffset) {
    this.generation = generation;
    this.projection = projection;
    this.nextOffset = startOffset;
  }

  /** Maker fill details for constructing a valid trade event. */
  record FillOrder(
      String makerOrderId, long fillQuantity, long makerRemainingLeaves, long priceUnits) {
    static FillOrder full(String makerOrderId, long fillQuantity, long priceUnits) {
      return new FillOrder(makerOrderId, fillQuantity, 0L, priceUnits);
    }

    static FillOrder partial(
        String makerOrderId, long fillQuantity, long makerRemainingLeaves, long priceUnits) {
      return new FillOrder(makerOrderId, fillQuantity, makerRemainingLeaves, priceUnits);
    }
  }

  MatchingEvent rested(
      VenueInstrument instrument, String orderId, long quantity, long priceUnits) {
    final UUID commandId = UUID.randomUUID();
    return MatchingEvent.newBuilder()
        .setSchemaVersion(1)
        .setEventId(ByteString.copyFrom(MatchingEventKey.encode(commandId, 0)))
        .setTradingSessionId(generation.tradingSessionId())
        .setPartitionId(0)
        .setSourceCommandId(commandId.toString())
        .setSourceInputOffset(nextOffset)
        .setOutputIndex(0)
        .setArtifactIdentity(ArtifactIdentity.newBuilder()
            .setTradingDay(generation.artifactDay().toString())
            .setContentSha256(generation.artifactSha256()))
        .setRoutingAlgorithmVersion(generation.routingAlgorithmVersion())
        .setEventType(MatchingEventType.MATCHING_EVENT_TYPE_ORDER_RESTED)
        .setOrderRested(OrderRested.newBuilder()
            .setOrderId(orderId)
            .setAccountId(makerAccountId)
            .setInstrument(instrument)
            .setSide(Side.SIDE_BUY)
            .setLeavesQuantityShares(quantity)
            .setRestingPriceUnits(priceUnits))
        .build();
  }

  MatchingEvent trade(
      VenueInstrument instrument, FillOrder fill, long executedAtUnixMs) {
    return trade(instrument, fill, fill.fillQuantity(), executedAtUnixMs);
  }

  MatchingEvent trade(
      VenueInstrument instrument,
      FillOrder fill,
      long makerCumulativeQuantity,
      long executedAtUnixMs) {
    final UUID commandId = UUID.randomUUID();
    final var maker = TradeLeg.newBuilder()
        .setOrderId(fill.makerOrderId())
        .setAccountId(makerAccountId)
        .setSide(Side.SIDE_BUY)
        .setCumulativeQuantityShares(makerCumulativeQuantity)
        .setLeavesQuantityShares(fill.makerRemainingLeaves())
        .setAveragePriceUnits(fill.priceUnits())
        .setResultingState(fill.makerRemainingLeaves() == 0L
            ? TradeLegState.TRADE_LEG_STATE_FILLED
            : TradeLegState.TRADE_LEG_STATE_PARTIALLY_FILLED);
    final var taker = TradeLeg.newBuilder()
        .setOrderId(UUID.randomUUID().toString())
        .setAccountId(UUID.randomUUID().toString())
        .setSide(Side.SIDE_SELL)
        .setCumulativeQuantityShares(fill.fillQuantity())
        .setLeavesQuantityShares(0)
        .setAveragePriceUnits(fill.priceUnits())
        .setResultingState(TradeLegState.TRADE_LEG_STATE_FILLED);
    return MatchingEvent.newBuilder()
        .setSchemaVersion(1)
        .setEventId(ByteString.copyFrom(MatchingEventKey.encode(commandId, 0)))
        .setTradingSessionId(generation.tradingSessionId())
        .setPartitionId(0)
        .setSourceCommandId(commandId.toString())
        .setSourceInputOffset(nextOffset)
        .setOutputIndex(0)
        .setArtifactIdentity(ArtifactIdentity.newBuilder()
            .setTradingDay(generation.artifactDay().toString())
            .setContentSha256(generation.artifactSha256()))
        .setRoutingAlgorithmVersion(generation.routingAlgorithmVersion())
        .setEventType(MatchingEventType.MATCHING_EVENT_TYPE_TRADE_EXECUTED)
        .setTradeExecuted(TradeExecuted.newBuilder()
            .setInstrument(instrument)
            .setMaker(maker)
            .setTaker(taker)
            .setAggressorSide(Side.SIDE_SELL)
            .setQuantityShares(fill.fillQuantity())
            .setPriceUnits(fill.priceUnits())
            .setExecutedAtUnixMs(executedAtUnixMs))
        .build();
  }

  BookSnapshot apply(Connection tx, MatchingEvent event, long observedAtMs) throws Exception {
    final var result = applyRaw(tx, event, observedAtMs);
    assertThat(result.outcome()).isEqualTo(JdbcSourceLedger.Outcome.APPENDED);
    tx.commit();
    return result.visibleSnapshot().orElseThrow();
  }

  BookProjectionService.ApplyResult applyRaw(
      Connection tx, MatchingEvent event, long observedAtMs) throws Exception {
    final long offset = nextOffset++;
    final var record = kafkaRecord(0, offset, observedAtMs, event);
    final var source = projection.validate(record, generation);
    return projection.apply(tx, source);
  }

  static ConsumerRecord<byte[], byte[]> kafkaRecord(
      int partition, long offset, long observedAtMs, MatchingEvent event) {
    final byte[] key = event.getEventId().toByteArray();
    final byte[] value = event.toByteArray();
    return new ConsumerRecord<>(
        "matching.events", partition, offset, observedAtMs, TimestampType.CREATE_TIME,
        key.length, value.length, key, value, new RecordHeaders(), Optional.empty());
  }
}
