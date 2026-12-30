package com.simplematch.tools.riskmatchinge2e;

import static com.simplematch.tools.riskmatchinge2e.MatchingEventFixtures.cancelledEvent;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.proto.v1.Side;
import com.simplematch.proto.v1.VenueInstrument;
import com.simplematch.proto.v1.matching.CancelOrder;
import com.simplematch.proto.v1.matching.CommandHeader;
import com.simplematch.proto.v1.matching.MatchingCommand;
import com.simplematch.proto.v1.matching.MatchingEvent;
import com.simplematch.proto.v1.matching.MatchingEventType;
import com.simplematch.proto.v1.matching.OrderRested;
import com.simplematch.proto.v1.matching.OrderTerminal;
import com.simplematch.proto.v1.matching.TradeExecuted;
import com.simplematch.proto.v1.matching.TradeLeg;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import tools.jackson.databind.ObjectMapper;

@EmbeddedKafka(partitions = 5, topics = {"matching.commands", "matching.events"})
class MatchingEventObservationMainTest {
  private static final String COMMAND_ID = "0198a000-0000-7000-8000-000000000003";
  private static final String ORDER_ID = "0198a000-0000-7000-8000-000000000004";

  @Test
  void commandAndEventObservationShareOneDeadline() {
    assertThatThrownBy(() -> MatchingEventObservationMain.ObservationArguments.remaining(
        System.nanoTime() - Duration.ofMillis(1).toNanos()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("observation deadline expired");
    final Duration available = MatchingEventObservationMain.ObservationArguments.remaining(
        System.nanoTime() + Duration.ofSeconds(20).toNanos());
    assertThat(available).isPositive().isLessThan(Duration.ofSeconds(21));
  }

  @Test
  void commandProbeCapsMetadataAndCloseToTheOriginalMonotonicDeadline() {
    final var clock = new AtomicLong(100L);
    final var deadline = new KafkaRecordObserver.CommandDeadline(1_000_000_100L, clock::get);

    assertThat(deadline.requireRemaining(Duration.ofSeconds(15)))
        .isEqualTo(Duration.ofSeconds(1));
    clock.set(900_000_100L);
    assertThat(deadline.requireRemaining(Duration.ofSeconds(15)))
        .isEqualTo(Duration.ofMillis(100));
    assertThat(deadline.closeTimeout(Duration.ofSeconds(5)))
        .isEqualTo(Duration.ofMillis(100));
    clock.set(1_000_000_100L);
    assertThatThrownBy(() -> deadline.requireRemaining(Duration.ofSeconds(15)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("command observation deadline expired");
    assertThat(deadline.closeTimeout(Duration.ofSeconds(5))).isZero();
  }

  @Test
  @Timeout(90)
  @ExtendWith(OutputCaptureExtension.class)
  void mainObservesFivePartitionCommandBoundaryAndExactMatchingEventKey(
      EmbeddedKafkaBroker broker, CapturedOutput output) throws Exception {
    final var json = tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build();
    final String boundary = commandBoundary(json, 5);
    final var command = MatchingCommand.newBuilder()
        .setHeader(CommandHeader.newBuilder().setCommandId(COMMAND_ID).setPartitionId(4))
        .setCancelOrder(CancelOrder.newBuilder()
            .setOrderId(ORDER_ID)
            .setAccountId("0198a000-0000-7000-8000-000000000005")
            .setInstrument(VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("1101"))
            .setSide(Side.SIDE_BUY))
        .build();
    final var event = cancelledEvent("2026-08-27-regular", 4,
        UUID.fromString(COMMAND_ID), ORDER_ID);
    final byte[] eventId = event.getEventId().toByteArray();
    assertThat(eventId).hasSize(20);

    try (var producer = new KafkaProducer<byte[], byte[]>(Map.of(
        ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString(),
        ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName(),
        ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName()))) {
      producer.send(new ProducerRecord<>("matching.commands", 4,
          COMMAND_ID.getBytes(StandardCharsets.UTF_8), command.toByteArray()))
          .get(15, TimeUnit.SECONDS);
      producer.send(new ProducerRecord<>("matching.events", 4,
          eventId, event.toByteArray())).get(15, TimeUnit.SECONDS);
    }

    MatchingEventObservationMain.main(mainOptions(
        broker.getBrokersAsString(), boundary, "FIVE_PARTITIONS"));
    final var observation = json.reader()
        .with(tools.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
        .readTree(output.getOut());
    final var observedCommand = observation.required("command");
    assertThat(observedCommand.required("topic").asString()).isEqualTo("matching.commands");
    assertThat(observedCommand.required("partition").asInt()).isEqualTo(4);
    assertThat(observedCommand.required("offset").asLong()).isZero();
    assertThat(observedCommand.required("physicalDeliveryCount").asInt()).isEqualTo(1);
    assertThat(observedCommand.required("commandId").asString()).isEqualTo(COMMAND_ID);
    assertThat(observedCommand.required("commandType").asString()).isEqualTo("CANCEL_ORDER");

    final String eventIdHex = HexFormat.of().formatHex(eventId);
    final var observedEvent = observation.required("event");
    assertThat(observedEvent.required("location").required("partition").asInt()).isEqualTo(4);
    assertThat(observedEvent.required("location").required("offset").asLong()).isZero();
    assertThat(observedEvent.required("event").required("eventId").asString())
        .isEqualTo(eventIdHex);
    assertThat(observedEvent.has("recordKeyHex")).isFalse();
    assertThat(observedEvent.has("startOffset")).isFalse();
  }

  @Test
  @Timeout(30)
  @ExtendWith(OutputCaptureExtension.class)
  void mainRejectsOutOfRangePartitionBoundary(
      EmbeddedKafkaBroker broker, CapturedOutput output) throws Exception {
    final var json = tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build();
    final String boundary = commandBoundary(json, 6);
    assertThatThrownBy(() -> MatchingEventObservationMain.main(mainOptions(
        broker.getBrokersAsString(), boundary, "FIVE_PARTITIONS")))
        .isInstanceOf(tools.jackson.databind.DatabindException.class)
        .hasMessageContaining("partition must be between 0 and 4");
    assertThat(output.getOut()).isEmpty();
  }

  private static String commandBoundary(ObjectMapper json, int partitions)
      throws Exception {
    return json.writeValueAsString(java.util.Map.of(
        "topic", "matching.commands",
        "partitions", IntStream.range(0, partitions)
            .mapToObj(partition -> java.util.Map.of("partition", partition, "offset", 0))
            .toList()));
  }

  private static String[] mainOptions(String bootstrap, String boundary, String profile) {
    return new String[] {
        "--bootstrap", bootstrap, "--topic", "matching.events", "--partition", "4",
        "--start-offset", "0", "--command-id", COMMAND_ID, "--order-id", ORDER_ID,
        "--timeout-seconds", "15",
        "--commands-before", boundary, "--topology-profile", profile
    };
  }

  @Test
  void selectsOnlyTheSupportedLocalTopology() {
    final var local = MatchingEventObservationMain.ObservationArguments.parse(
        observationOptions("FIVE_PARTITIONS", "4"));
    assertThat(local.source().topologyProfile()).isEqualTo(MatchingTopologyProfile.FIVE_PARTITIONS);
    assertThat(local.commandsBefore()).isEqualTo("{}");

    assertThatThrownBy(() -> MatchingEventObservationMain.ObservationArguments.parse(
        observationOptions("FIVE_PARTITIONS", "5")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("--partition must be between 0 and 4");
    assertThatThrownBy(() -> MatchingEventObservationMain.ObservationArguments.parse(
        observationOptions("UNSUPPORTED", "4")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("unsupported Kafka observation topology profile");

    final String[] explicit = observationOptions("FIVE_PARTITIONS", "4");
    final var defaults = MatchingEventObservationMain.ObservationArguments.parse(
        Arrays.copyOf(explicit, explicit.length - 2));
    assertThat(defaults.source().topologyProfile())
        .isEqualTo(MatchingTopologyProfile.FIVE_PARTITIONS);
  }

  @Test
  void rejectsCommandBoundariesThatDoNotMatchTheApprovedProfile() {
    final var five = commandPositions(5);
    MatchingEventObservationMain.ObservationArguments.requireCommandBoundary(
        five, MatchingTopologyProfile.FIVE_PARTITIONS);
    assertThatThrownBy(() -> commandPositions(15))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("partition");
  }

  private static KafkaObservationSession.TopicEndPositions commandPositions(int count) {
    return new KafkaObservationSession.TopicEndPositions("matching.commands",
        IntStream.range(0, count).mapToObj(partition ->
            new KafkaObservationSession.PartitionEndOffset(partition, 1L)).toList());
  }

  private static String[] observationOptions(String profile, String partition) {
    return new String[] {
        "--bootstrap", "kafka:9092", "--topic", "matching.events", "--partition", partition,
        "--start-offset", "0", "--command-id", "0198a000-0000-7000-8000-000000000003",
        "--order-id", "0198a000-0000-7000-8000-000000000004",
        "--timeout-seconds", "5",
        "--commands-before", "{}", "--topology-profile", profile
    };
  }

  @Test
  void matchesOwningOrderAcrossFinalEventShapes() {
    final String orderId = "0198a000-0000-7000-8000-000000000001";

    final MatchingEvent rested =
        MatchingEvent.newBuilder()
            .setEventType(MatchingEventType.MATCHING_EVENT_TYPE_ORDER_RESTED)
            .setOrderRested(OrderRested.newBuilder().setOrderId(orderId))
            .build();
    final MatchingEvent trade =
        MatchingEvent.newBuilder()
            .setEventType(MatchingEventType.MATCHING_EVENT_TYPE_TRADE_EXECUTED)
            .setTradeExecuted(
                TradeExecuted.newBuilder().setTaker(TradeLeg.newBuilder().setOrderId(orderId)))
            .build();
    final MatchingEvent cancelled =
        MatchingEvent.newBuilder()
            .setEventType(MatchingEventType.MATCHING_EVENT_TYPE_ORDER_CANCELLED)
            .setOrderCancelled(OrderTerminal.newBuilder().setOrderId(orderId))
            .build();
    final MatchingEvent expired =
        MatchingEvent.newBuilder()
            .setEventType(MatchingEventType.MATCHING_EVENT_TYPE_ORDER_EXPIRED)
            .setOrderExpired(OrderTerminal.newBuilder().setOrderId(orderId))
            .build();

    assertThat(MatchingEventObservationMain.matchesOrder(rested, orderId)).isTrue();
    assertThat(MatchingEventObservationMain.matchesOrder(trade, orderId)).isTrue();
    assertThat(MatchingEventObservationMain.matchesOrder(cancelled, orderId)).isTrue();
    assertThat(MatchingEventObservationMain.matchesOrder(expired, orderId)).isTrue();
    assertThat(
            MatchingEventObservationMain.matchesOrder(
                rested, "0198a000-0000-7000-8000-000000000002"))
        .isFalse();
  }

  @Test
  void observesOnlyRecordsAtOrBeyondTheRequestedStartOffset() throws Exception {
    final String tradingSessionId = "2026-08-27-regular";
    final int partition = 4;
    final long startOffset = 100L;
    final UUID commandId = UUID.fromString("0198a000-0000-7000-8000-000000000003");
    final String orderId = "0198a000-0000-7000-8000-000000000004";
    final MatchingEvent event = cancelledEvent(tradingSessionId, partition, commandId, orderId);
    final ConsumerRecord<byte[], byte[]> record =
        new ConsumerRecord<>(
            "matching.events", partition, startOffset + 1,
            event.getEventId().toByteArray(), event.toByteArray());

    final var arguments = new MatchingEventObservationMain.ObservationArguments(
        new MatchingEventObservationMain.SourceCursor(
            "kafka:9092", "matching.events", partition, startOffset,
            MatchingTopologyProfile.FIVE_PARTITIONS),
        new MatchingEventObservationMain.CorrelationTarget(commandId.toString(), orderId),
        Duration.ofSeconds(5), null);
    final var earlier = new ConsumerRecord<>(
        "matching.events", partition, startOffset - 1,
        event.getEventId().toByteArray(), event.toByteArray());
    assertThat(MatchingEventObservationMain.matchingObservation(earlier, arguments)).isNull();
    final MatchingEventObservationMain.Observation observation =
        MatchingEventObservationMain.matchingObservation(record, arguments);

    assertThat(observation.location().offset()).isEqualTo(startOffset + 1);
    assertThat(observation.event().eventId()).isEqualTo(HexFormat.of().formatHex(record.key()));
    assertThat(observation.context().sourceInputOffset()).isEqualTo(10);
    assertThat(observation.restedOrder()).isNull();
    assertThat(observation.terminalOrder().leavesQuantityShares()).isEqualTo(1000);
    assertThat(observation.terminalOrder().reason()).isEqualTo("CANCELLATION_REASON_USER_REQUEST");

  }

  @Test
  void observesNewCancelCommandWithoutInventingAnotherReservationOrOrderQuantity() {
    final String commandId = "0198a000-0000-7000-8000-000000000003";
    final var command = MatchingCommand.newBuilder()
        .setHeader(CommandHeader.newBuilder().setCommandId(commandId).setPartitionId(4))
        .setCancelOrder(CancelOrder.newBuilder()
            .setOrderId("0198a000-0000-7000-8000-000000000004")
            .setAccountId("0198a000-0000-7000-8000-000000000005")
            .setInstrument(VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("1101"))
            .setSide(Side.SIDE_BUY))
        .build();
    final var observed = new KafkaMatchingCommandProbe.ProbeResult(
        new KafkaMatchingCommandProbe.RecordMetadata(4, 12, commandId),
        1, new Bytes(command.toByteArray()));
    final var evidence = MatchingEventObservationMain.commandEvidence(observed);
    assertThat(evidence).containsEntry("commandType", "CANCEL_ORDER")
        .containsEntry("orderId", command.getCancelOrder().getOrderId())
        .doesNotContainKeys("quantityShares", "priceUnits", "reservationId", "payloadBase64");
  }

  @Test
  void rejectsLogicalEventPartitionDifferentFromPhysicalKafkaPlacement() {
    final UUID command = UUID.fromString("0198a000-0000-7000-8000-000000000003");
    final String order = "0198a000-0000-7000-8000-000000000004";
    // Both partitions are valid in the current topology; their mismatch is a transport error.
    final var event = cancelledEvent("2026-08-27-regular", 3, command, order);
    final var arguments = new MatchingEventObservationMain.ObservationArguments(
        new MatchingEventObservationMain.SourceCursor(
            "kafka:9092", "matching.events", 4, 0, MatchingTopologyProfile.FIVE_PARTITIONS),
        new MatchingEventObservationMain.CorrelationTarget(command.toString(), order),
        Duration.ofSeconds(5), null);
    final var physicallyMisplaced = new ConsumerRecord<byte[], byte[]>(
        "matching.events", 4, 1, event.getEventId().toByteArray(), event.toByteArray());
    assertThatThrownBy(() -> MatchingEventObservationMain.matchingObservation(
        physicallyMisplaced, arguments)).isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("partition");
  }

  @Test
  void rejectsWrongOrMissingPhysicalKafkaKeyForAnOtherwiseValidEvent() {
    final UUID command = UUID.fromString("0198a000-0000-7000-8000-000000000003");
    final String order = "0198a000-0000-7000-8000-000000000004";
    final var event = cancelledEvent("2026-08-27-regular", 4, command, order);
    final var arguments = new MatchingEventObservationMain.ObservationArguments(
        new MatchingEventObservationMain.SourceCursor(
            "kafka:9092", "matching.events", 4, 0, MatchingTopologyProfile.FIVE_PARTITIONS),
        new MatchingEventObservationMain.CorrelationTarget(command.toString(), order),
        Duration.ofSeconds(5), null);
    final byte[] wrongKey = event.getEventId().toByteArray().clone();
    wrongKey[0] ^= 1;

    for (byte[] key : new byte[][] {null, wrongKey, new byte[] {1}}) {
      final var record = new ConsumerRecord<>(
          "matching.events", 4, 42, key, event.toByteArray());
      assertThatThrownBy(() -> MatchingEventObservationMain.matchingObservation(record, arguments))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("Kafka key");
    }
  }

  @Test
  void rejectsWrongPhysicalKafkaKeyBeforeFilteringByCommandId() {
    final UUID command = UUID.fromString("0198a000-0000-7000-8000-000000000003");
    final var event = cancelledEvent("2026-08-27-regular", 4, command,
        "0198a000-0000-7000-8000-000000000004");
    final var arguments = new MatchingEventObservationMain.ObservationArguments(
        new MatchingEventObservationMain.SourceCursor(
            "kafka:9092", "matching.events", 4, 0, MatchingTopologyProfile.FIVE_PARTITIONS),
        new MatchingEventObservationMain.CorrelationTarget(
            "0198a000-0000-7000-8000-000000000006",
            "0198a000-0000-7000-8000-000000000007"),
        Duration.ofSeconds(5), null);
    final var record = new ConsumerRecord<>(
        "matching.events", 4, 43, new byte[32], event.toByteArray());
    assertThatThrownBy(() -> MatchingEventObservationMain.matchingObservation(record, arguments))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Kafka key");
  }

  @Test
  void capturesRestedBusinessFactsWithoutRawPayloads() throws Exception {
    final UUID commandId = UUID.fromString("0198a000-0000-7000-8000-000000000003");
    final String orderId = "0198a000-0000-7000-8000-000000000004";
    final MatchingEvent event = cancelledEvent("2026-08-27-regular", 4, commandId, orderId)
        .toBuilder()
        .setEventType(MatchingEventType.MATCHING_EVENT_TYPE_ORDER_RESTED)
        .setOrderRested(OrderRested.newBuilder()
            .setOrderId(orderId)
            .setAccountId("0198a000-0000-7000-8000-000000000005")
            .setInstrument(VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("1101"))
            .setSide(Side.SIDE_BUY)
            .setLeavesQuantityShares(1000)
            .setRestingPriceUnits(569000))
        .build();
    final var arguments = new MatchingEventObservationMain.ObservationArguments(
        new MatchingEventObservationMain.SourceCursor(
            "kafka:9092", "matching.events", 4, 0, MatchingTopologyProfile.FIVE_PARTITIONS),
        new MatchingEventObservationMain.CorrelationTarget(commandId.toString(), orderId),
        Duration.ofSeconds(5), null);
    final var observation = MatchingEventObservationMain.matchingObservation(
        new ConsumerRecord<>("matching.events", 4, 0,
            event.getEventId().toByteArray(), event.toByteArray()), arguments);

    assertThat(observation.restedOrder().leavesQuantityShares()).isEqualTo(1000);
    assertThat(observation.restedOrder().restingPriceUnits()).isEqualTo(569000);
    assertThat(observation.restedOrder().order().accountId()).endsWith("0005");
    assertThat(observation.context().tradingDay()).isEqualTo("2026-08-27");
    final String json = new ObjectMapper().writeValueAsString(observation);
    assertThat(new ObjectMapper().readTree(json)
        .path("restedOrder").path("order").path("orderId").asString())
        .isEqualTo(orderId);
    assertThat(json).contains("\"symbol\":\"1101\"").doesNotContain("payloadBase64");
  }

}
