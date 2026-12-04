package com.simplematch.tools.riskmatchinge2e;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.ByteString;
import com.simplematch.contracts.common.v2.Side;
import com.simplematch.contracts.common.v2.VenueInstrument;
import com.simplematch.contracts.matching.runtime.v1.ArtifactIdentity;
import com.simplematch.contracts.matching.runtime.v1.CancelOrder;
import com.simplematch.contracts.matching.runtime.v1.CancellationReason;
import com.simplematch.contracts.matching.runtime.v1.CommandHeader;
import com.simplematch.contracts.matching.runtime.v1.MatchingCommand;
import com.simplematch.contracts.matching.runtime.v1.MatchingEvent;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventIdentityV1;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventType;
import com.simplematch.contracts.matching.runtime.v1.OrderRested;
import com.simplematch.contracts.matching.runtime.v1.OrderTerminal;
import com.simplematch.contracts.matching.runtime.v1.TradeExecuted;
import com.simplematch.contracts.matching.runtime.v1.TradeLeg;
import com.simplematch.marketreference.MatchingTopologyProfile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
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
import org.junit.jupiter.api.io.TempDir;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;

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
  void mainObservesFivePartitionCommandBoundaryAndExactMatchingEventKey(
      EmbeddedKafkaBroker broker, @TempDir Path temporaryDirectory) throws Exception {
    final var json = new ObjectMapper().findAndRegisterModules();
    final Path boundary = writeCommandBoundary(json, temporaryDirectory, 5);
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
    assertThat(eventId).hasSize(32);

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

    final Path evidence = temporaryDirectory.resolve("local-evidence");
    MatchingEventObservationMain.main(mainOptions(
        broker.getBrokersAsString(), boundary, evidence, "LOCAL_5_400"));

    final var observedCommand = json.readTree(
        evidence.resolve("matching-command-observation.json").toFile());
    assertThat(observedCommand.required("topic").asText()).isEqualTo("matching.commands");
    assertThat(observedCommand.required("partition").asInt()).isEqualTo(4);
    assertThat(observedCommand.required("offset").asLong()).isZero();
    assertThat(observedCommand.required("physicalDeliveryCount").asInt()).isEqualTo(1);
    assertThat(observedCommand.required("commandId").asText()).isEqualTo(COMMAND_ID);
    assertThat(observedCommand.required("commandType").asText()).isEqualTo("CANCEL_ORDER");

    final String eventIdHex = HexFormat.of().formatHex(eventId);
    final var observedEvent = json.readTree(
        evidence.resolve("matching-event-observation.json").toFile());
    assertThat(observedEvent.required("partition").asInt()).isEqualTo(4);
    assertThat(observedEvent.required("offset").asLong()).isZero();
    assertThat(observedEvent.required("eventId").asText()).isEqualTo(eventIdHex);
    assertThat(observedEvent.required("recordKeyHex").asText()).isEqualTo(eventIdHex);
    final var verdict = json.readTree(
        evidence.resolve("matching-event-observer-verdict.json").toFile());
    assertThat(verdict.required("status").asText()).isEqualTo("PASS");
    assertThat(verdict.required("recordKeyHex").asText()).isEqualTo(eventIdHex);
  }

  @Test
  @Timeout(30)
  void mainRejectsFifteenPartitionBoundaryForExplicitLocalProfile(
      EmbeddedKafkaBroker broker, @TempDir Path temporaryDirectory) throws Exception {
    final var json = new ObjectMapper().findAndRegisterModules();
    final Path boundary = writeCommandBoundary(json, temporaryDirectory, 15);
    final Path evidence = temporaryDirectory.resolve("invalid-local-boundary");

    assertThatThrownBy(() -> MatchingEventObservationMain.main(mainOptions(
        broker.getBrokersAsString(), boundary, evidence, "LOCAL_5_400")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("partition count differs from the selected topology profile");
    assertThat(json.readTree(evidence.resolve("matching-event-observer-verdict.json").toFile())
        .required("status").asText()).isEqualTo("FAIL");
    assertThat(Files.exists(evidence.resolve("matching-command-observation.json"))).isFalse();
  }

  @Test
  @Timeout(45)
  void mainRejectsActualFivePartitionBrokerForExplicitStandardProfile(
      EmbeddedKafkaBroker broker, @TempDir Path temporaryDirectory) throws Exception {
    final var json = new ObjectMapper().findAndRegisterModules();
    final Path boundary = writeCommandBoundary(json, temporaryDirectory, 15);
    final Path evidence = temporaryDirectory.resolve("invalid-standard-broker");

    assertThatThrownBy(() ->
            MatchingEventObservationMain.main(
                mainOptions(broker.getBrokersAsString(), boundary, evidence, "STANDARD_15_150")))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining(
            "matching.commands has 5 partitions. The selected profile requires 15");
    assertThat(
            json.readTree(evidence.resolve("matching-event-observer-verdict.json").toFile())
                .required("status")
                .asText())
        .isEqualTo("FAIL");
    assertThat(Files.exists(evidence.resolve("matching-command-observation.json"))).isFalse();
  }

  private static Path writeCommandBoundary(ObjectMapper json, Path directory, int partitions)
      throws Exception {
    final Path boundary = directory.resolve("commands-before.json");
    json.writeValue(boundary.toFile(), new KafkaObservationSession.TopicEndPositions(
        "matching.commands", IntStream.range(0, partitions)
            .mapToObj(partition -> new KafkaObservationSession.PartitionEndOffset(partition, 0))
            .toList()));
    return boundary;
  }

  private static String[] mainOptions(String bootstrap, Path boundary, Path evidence,
      String profile) {
    return new String[] {
        "--bootstrap", bootstrap, "--topic", "matching.events", "--partition", "4",
        "--start-offset", "0", "--command-id", COMMAND_ID, "--order-id", ORDER_ID,
        "--timeout-seconds", "15", "--evidence-dir", evidence.toString(),
        "--commands-before", boundary.toString(), "--topology-profile", profile
    };
  }

  @Test
  void requiresExplicitLocalTopologyForFivePartitionCommandObservation() {
    final var local = MatchingEventObservationMain.ObservationArguments.parse(
        observationOptions("LOCAL_5_400", "4"));
    assertThat(local.topologyProfile()).isEqualTo(MatchingTopologyProfile.LOCAL_5_400);
    assertThat(local.commandsBefore()).isEqualTo(Path.of("build/commands-before.json"));

    assertThatThrownBy(() -> MatchingEventObservationMain.ObservationArguments.parse(
        observationOptions("LOCAL_5_400", "5")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("--partition must be between 0 and 4");
    assertThatThrownBy(() -> MatchingEventObservationMain.ObservationArguments.parse(
        observationOptions("UNSUPPORTED", "4")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("unsupported Kafka observation topology profile");

    final var standard = MatchingEventObservationMain.ObservationArguments.parse(
        observationOptions("STANDARD_15_150", "14"));
    assertThat(standard.topologyProfile()).isEqualTo(MatchingTopologyProfile.STANDARD_15_150);
    final String[] explicit = observationOptions("STANDARD_15_150", "14");
    final var legacy = MatchingEventObservationMain.ObservationArguments.parse(
        Arrays.copyOf(explicit, explicit.length - 2));
    assertThat(legacy.topologyProfile()).isEqualTo(MatchingTopologyProfile.STANDARD_15_150);
  }

  @Test
  void rejectsCommandBoundariesThatDoNotMatchTheApprovedProfile() {
    final var five = commandPositions(5);
    final var fifteen = commandPositions(15);
    MatchingEventObservationMain.ObservationArguments.requireCommandBoundary(
        five, MatchingTopologyProfile.LOCAL_5_400);
    MatchingEventObservationMain.ObservationArguments.requireCommandBoundary(
        fifteen, MatchingTopologyProfile.STANDARD_15_150);
    assertThatThrownBy(() ->
            MatchingEventObservationMain.ObservationArguments.requireCommandBoundary(
                fifteen, MatchingTopologyProfile.LOCAL_5_400))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("selected topology profile");
    assertThatThrownBy(() ->
            MatchingEventObservationMain.ObservationArguments.requireCommandBoundary(
                five, MatchingTopologyProfile.STANDARD_15_150))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("selected topology profile");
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
        "--timeout-seconds", "5", "--evidence-dir", "build/evidence",
        "--commands-before", "build/commands-before.json", "--topology-profile", profile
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
  void carriesConfiguredStartOffsetIntoMatchedObservation() throws Exception {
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

    final MatchingEventObservationMain.Observation observation =
        MatchingEventObservationMain.matchingObservation(
            record,
            new MatchingEventObservationMain.ObservationArguments(
                "kafka:9092",
                "matching.events",
                partition,
                startOffset,
                commandId.toString(),
                orderId,
                Duration.ofSeconds(5),
                Path.of("build/evidence"), null));

    assertThat(observation.startOffset()).isEqualTo(startOffset);
    assertThat(observation.offset()).isEqualTo(startOffset + 1);
    assertThat(observation.recordKeyHex()).isEqualTo(observation.eventId());
    assertThat(observation.context().sourceInputOffset()).isEqualTo(10);
    assertThat(observation.restedOrder()).isNull();
    assertThat(observation.terminalOrder().leavesQuantityShares()).isEqualTo(1000);
    assertThat(observation.terminalOrder().reason()).isEqualTo("CANCELLATION_REASON_USER_REQUEST");

    final ObjectMapper json = new ObjectMapper().findAndRegisterModules();
    assertThat(json.readTree(json.writeValueAsString(observation)).path("startOffset").asLong())
        .isEqualTo(startOffset);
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
        new KafkaMatchingCommandProbe.RecordMetadata(4, 12, 1234, commandId),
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
    // The envelope and deterministic event ID are internally valid for partition 5.
    final var event = cancelledEvent("2026-08-27-regular", 5, command, order);
    final var arguments = new MatchingEventObservationMain.ObservationArguments(
        "kafka:9092", "matching.events", 4, 0, command.toString(), order,
        Duration.ofSeconds(5), Path.of("build/evidence"), null);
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
        "kafka:9092", "matching.events", 4, 0, command.toString(), order,
        Duration.ofSeconds(5), Path.of("build/evidence"), null);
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
        "kafka:9092", "matching.events", 4, 0,
        "0198a000-0000-7000-8000-000000000006",
        "0198a000-0000-7000-8000-000000000007",
        Duration.ofSeconds(5), Path.of("build/evidence"), null);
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
        "kafka:9092", "matching.events", 4, 0, commandId.toString(), orderId,
        Duration.ofSeconds(5), Path.of("build/evidence"), null);
    final var observation = MatchingEventObservationMain.matchingObservation(
        new ConsumerRecord<>("matching.events", 4, 0,
            event.getEventId().toByteArray(), event.toByteArray()), arguments);

    assertThat(observation.restedOrder().leavesQuantityShares()).isEqualTo(1000);
    assertThat(observation.restedOrder().restingPriceUnits()).isEqualTo(569000);
    assertThat(observation.restedOrder().accountId()).endsWith("0005");
    assertThat(observation.context().tradingDay()).isEqualTo("2026-08-27");
    final String json = new ObjectMapper().writeValueAsString(observation);
    assertThat(new ObjectMapper().readTree(json).path("restedOrder").path("orderId").asText())
        .isEqualTo(orderId);
    assertThat(json).contains("\"symbol\":\"1101\"").doesNotContain("payloadBase64");
  }

  static MatchingEvent cancelledEvent(
      String tradingSessionId, int partition, UUID commandId, String orderId) {
    final String artifactSha256 = "a".repeat(64);
    return MatchingEvent.newBuilder()
        .setSchemaVersion(1)
        .setIdentityVersion(1)
        .setEventId(
            ByteString.copyFrom(
                MatchingEventIdentityV1.eventId(tradingSessionId, partition, commandId, 0)))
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
