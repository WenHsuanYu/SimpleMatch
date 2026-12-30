package com.simplematch.tools.riskmatchinge2e;

import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.proto.v1.matching.MatchingEvent;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.ObjectMapper;

/** Observes one exact Matching Event from a known Kafka partition and starting offset. */
public final class MatchingEventObservationMain {
  private static final Duration POLL_INTERVAL = Duration.ofMillis(250);

  private MatchingEventObservationMain() {}

  /** Runs one bounded exact-event observation and publishes the result on stdout. */
  public static void main(String[] args) throws Exception {
    final ObservationArguments arguments = ObservationArguments.parse(args);
    final ObjectMapper json =
        tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build();

    final long deadline = System.nanoTime() + arguments.timeout().toNanos();
    final var command = arguments.commandsBefore() == null
        ? null : observeCommand(arguments, json, deadline);
    final Observation observation = observe(arguments, ObservationArguments.remaining(deadline));
    ObservationArguments.remaining(deadline);
    final var result = command == null
        ? Map.of("event", observation) : Map.of("command", command, "event", observation);
    final var output = System.out;
    output.write((json.writeValueAsString(result) + "\n").getBytes(StandardCharsets.UTF_8));
    if (output.checkError()) {
      throw new IOException("Could not emit the Matching observation");
    }
  }

  private static Map<String, Object> observeCommand(
      ObservationArguments arguments, ObjectMapper json, long deadline) throws Exception {
    final KafkaObservationSession.TopicEndPositions positions =
        json.readerFor(KafkaObservationSession.TopicEndPositions.class)
            .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .readValue(arguments.commandsBefore());
    ObservationArguments.requireCommandBoundary(positions, arguments.source().topologyProfile());
    try (var probe = new KafkaMatchingCommandProbe(
        arguments.source().bootstrap(),
        new KafkaRecordObserver.TopicTarget(
            positions.topic(), arguments.source().topologyProfile()),
        "event-observer-" + UUID.randomUUID(),
        deadline)) {
      final var command = probe.awaitCommand(
          arguments.target().commandId(), arguments.source().partition(), positions.offsetMap(),
          ObservationArguments.remaining(deadline));
      return commandEvidence(command);
    }
  }

  /** Selects necessary order facts and physical location without serializing raw command bytes. */
  static Map<String, Object> commandEvidence(KafkaMatchingCommandProbe.ProbeResult result) {
    final var command = result.command();
    final var header = command.getHeader();
    if ((!command.hasNewOrder() && !command.hasCancelOrder())
        || !result.key().equals(header.getCommandId())
        || result.partition() != header.getPartitionId()) {
      throw new IllegalStateException("observed command is not a correlated order command");
    }
    if (command.hasCancelOrder()) {
      final var cancel = command.getCancelOrder();
      return Map.ofEntries(
          Map.entry("topic", "matching.commands"), Map.entry("partition", result.partition()),
          Map.entry("offset", result.offset()),
          Map.entry("physicalDeliveryCount", result.physicalDeliveryCount()),
          Map.entry("payloadSha256", result.payloadSha256()),
          Map.entry("commandType", "CANCEL_ORDER"),
          Map.entry("commandId", header.getCommandId()), Map.entry("orderId", cancel.getOrderId()),
          Map.entry("accountId", cancel.getAccountId()),
          Map.entry("venueMic", cancel.getInstrument().getVenueMic()),
          Map.entry("symbol", cancel.getInstrument().getSymbol()),
          Map.entry("side", cancel.getSide().name()),
          Map.entry("tradingDay", header.getArtifactIdentity().getTradingDay()),
          Map.entry("tradingSessionId", header.getTradingSessionId()),
          Map.entry("artifactContentSha256", header.getArtifactIdentity().getContentSha256()),
          Map.entry("routingAlgorithmVersion", header.getRoutingAlgorithmVersion()));
    }
    final var order = command.getNewOrder();
    return Map.ofEntries(
        Map.entry("topic", "matching.commands"), Map.entry("partition", result.partition()),
        Map.entry("offset", result.offset()),
        Map.entry("physicalDeliveryCount", result.physicalDeliveryCount()),
        Map.entry("payloadSha256", result.payloadSha256()),
        Map.entry("commandId", header.getCommandId()), Map.entry("orderId", order.getOrderId()),
        Map.entry("accountId", order.getAccountId()),
        Map.entry("venueMic", order.getInstrument().getVenueMic()),
        Map.entry("symbol", order.getInstrument().getSymbol()),
        Map.entry("side", order.getSide().name()),
        Map.entry("quantityShares", order.getQuantityShares()),
        Map.entry("priceUnits", order.getLimitPriceUnits()),
        Map.entry("orderType", order.getOrderType().name()),
        Map.entry("timeInForce", order.getTimeInForce().name()),
        Map.entry("tradingDay", header.getArtifactIdentity().getTradingDay()),
        Map.entry("tradingSessionId", header.getTradingSessionId()),
        Map.entry("artifactContentSha256", header.getArtifactIdentity().getContentSha256()),
        Map.entry("routingAlgorithmVersion", header.getRoutingAlgorithmVersion()));
  }

  private static Observation observe(ObservationArguments arguments, Duration timeout) {
    final TopicPartition topicPartition =
        new TopicPartition(arguments.source().topic(), arguments.source().partition());
    final long deadlineNanos = System.nanoTime() + timeout.toNanos();

    try (KafkaConsumer<byte[], byte[]> consumer =
        new KafkaConsumer<>(consumerProperties(arguments))) {
      consumer.assign(List.of(topicPartition));
      consumer.seek(topicPartition, arguments.source().startOffset());

      while (System.nanoTime() < deadlineNanos) {
        final ConsumerRecords<byte[], byte[]> records = consumer.poll(POLL_INTERVAL);
        for (ConsumerRecord<byte[], byte[]> record : records.records(topicPartition)) {
          final Observation observation = matchingObservation(record, arguments);
          if (observation != null) {
            return observation;
          }
        }
      }
    }

    throw new IllegalStateException(
        "The observer did not find the requested Matching Event before the deadline");
  }

  /**
   * Correlates one consumed record with the requested command and order.
   *
   * <p>Records before the configured seek lower bound and non-matching records return
   * {@code null} so callers can continue observing.
   *
   * @param record consumed Kafka record to inspect
   * @param arguments requested observation boundary and correlation identifiers
   * @return correlated evidence, or {@code null} when the record is outside the requested range or
   *     does not match
   * @throws IllegalStateException when a record contains an invalid Matching Event payload or its
   *     logical partition differs from the requested physical Kafka placement
   */
  static Observation matchingObservation(
      ConsumerRecord<byte[], byte[]> record, ObservationArguments arguments) {
    final SourceCursor source = arguments.source();
    final CorrelationTarget target = arguments.target();
    if (record.offset() < source.startOffset()) {
      return null;
    }
    final FinalMatchingEventEnvelope envelope =
        parse(record, source.topic(), source.partition());
    final MatchingEvent event = envelope.event();
    if (!record.topic().equals(source.topic()) || record.partition() != source.partition()
        || event.getPartitionId() != record.partition()) {
      throw new IllegalStateException(
          "The Kafka record topic, record partition, or Matching Event partition "
              + "does not match the observer request");
    }
    final boolean matchesCommand = event.getSourceCommandId().equals(target.commandId());
    final boolean matchesExpectedOrder = matchesOrder(event, target.orderId());
    if (!matchesCommand || !matchesExpectedOrder) {
      return null;
    }
    return new Observation(
        new PhysicalLocation(record.topic(), record.partition(), record.offset()),
        new EventIdentity(
            envelope.eventIdHex(),
            envelope.payloadSha256Hex(),
            event.getEventType().name(),
            event.getSourceCommandId(),
            target.orderId()),
        new EventContext(event.getSourceInputOffset(), event.getArtifactIdentity().getTradingDay(),
            event.getTradingSessionId(), event.getArtifactIdentity().getContentSha256(),
            event.getRoutingAlgorithmVersion()),
        restedOrderEvidence(event), terminalOrderEvidence(event));
  }

  private static TerminalOrderEvidence terminalOrderEvidence(MatchingEvent event) {
    if (!event.hasOrderCancelled() && !event.hasOrderExpired()) {
      return null;
    }
    final var order = event.hasOrderCancelled()
        ? event.getOrderCancelled() : event.getOrderExpired();
    return new TerminalOrderEvidence(
        new OrderRef(
            order.getOrderId(),
            order.getAccountId(),
            order.getInstrument().getVenueMic(),
            order.getInstrument().getSymbol(),
            order.getSide().name()),
        order.getLeavesQuantityShares(),
        order.getReason().name());
  }

  private static RestedOrderEvidence restedOrderEvidence(MatchingEvent event) {
    if (!event.hasOrderRested()) {
      return null;
    }
    final var order = event.getOrderRested();
    return new RestedOrderEvidence(
        new OrderRef(
            order.getOrderId(),
            order.getAccountId(),
            order.getInstrument().getVenueMic(),
            order.getInstrument().getSymbol(),
            order.getSide().name()),
        order.getLeavesQuantityShares(),
        order.getRestingPriceUnits());
  }

  private static FinalMatchingEventEnvelope parse(
      ConsumerRecord<byte[], byte[]> record, String topic, int partition) {
    final FinalMatchingEventEnvelope envelope;
    try {
      envelope = FinalMatchingEventEnvelope.parse(record.value());
    } catch (Exception invalid) {
      throw new IllegalStateException(
          "matching.events contains an invalid final event at "
              + topic
              + "-"
              + partition
              + "@"
              + record.offset(),
          invalid);
    }
    if (!Arrays.equals(record.key(), envelope.eventIdBytes())) {
      throw new IllegalStateException("matching.events Kafka key differs from Event ID at "
          + record.topic() + "-" + record.partition() + "@" + record.offset());
    }
    return envelope;
  }

  static boolean matchesOrder(MatchingEvent event, String orderId) {
    return switch (event.getEventType()) {
      case MATCHING_EVENT_TYPE_ORDER_RESTED ->
          event.getOrderRested().getOrderId().equals(orderId);
      case MATCHING_EVENT_TYPE_TRADE_EXECUTED ->
          event.getTradeExecuted().getMaker().getOrderId().equals(orderId)
              || event.getTradeExecuted().getTaker().getOrderId().equals(orderId);
      case MATCHING_EVENT_TYPE_ORDER_CANCELLED ->
          event.getOrderCancelled().getOrderId().equals(orderId);
      case MATCHING_EVENT_TYPE_ORDER_EXPIRED ->
          event.getOrderExpired().getOrderId().equals(orderId);
      case MATCHING_EVENT_TYPE_UNSPECIFIED, UNRECOGNIZED -> false;
    };
  }

  /**
   * Creates an isolated byte-preserving observer that reads committed records only.
   *
   * <p>Callers assign and seek explicitly; no auto-commit, offset reset or topic creation can hide
   * a missing delivery boundary. This contract is shared by observation and controlled redelivery.
   *
   * @param arguments bootstrap configuration for this bounded observation
   * @return independent consumer properties with byte-preserving, fail-closed settings
   */
  static Properties consumerProperties(ObservationArguments arguments) {
    final Properties properties = new Properties();
    properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, arguments.source().bootstrap());
    properties.put(ConsumerConfig.GROUP_ID_CONFIG, "matching-event-observer-" + UUID.randomUUID());
    properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
    properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");
    properties.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, "false");
    properties.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
    properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
    properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
    return properties;
  }

  /** Physical Kafka topic, partition, and offset where the correlated event appeared. */
  record PhysicalLocation(String topic, int partition, long offset) {}

  /** Correlated Matching Event identity, payload digest, type, and command/order linkage. */
  record EventIdentity(
      String eventId,
      String payloadSha256,
      String eventType,
      String sourceCommandId,
      String orderId) {}

  /** Evidence written for one correlated Matching Event record. */
  record Observation(
      PhysicalLocation location,
      EventIdentity event,
      EventContext context,
      RestedOrderEvidence restedOrder,
      TerminalOrderEvidence terminalOrder) {}

  /** Immutable input position and deployed session/artifact identities of the event. */
  record EventContext(long sourceInputOffset, String tradingDay, String tradingSessionId,
      String artifactContentSha256, String routingAlgorithmVersion) {}

  /** Shared order identity for rested and terminal Matching Event evidence. */
  record OrderRef(
      String orderId, String accountId, String venueMic, String symbol, String side) {}

  /** Only the business fields necessary to establish that an admitted order really rested. */
  record RestedOrderEvidence(OrderRef order, long leavesQuantityShares, long restingPriceUnits) {}

  /** Unfilled quantity cancelled or expired, not a claim that those shares were filled. */
  record TerminalOrderEvidence(OrderRef order, long leavesQuantityShares, String reason) {}

  /** Kafka bootstrap, topic, partition seek boundary, and expected topology profile. */
  record SourceCursor(
      String bootstrap,
      String topic,
      int partition,
      long startOffset,
      MatchingTopologyProfile topologyProfile) {}

  /** Command and order identifiers correlated against Matching Event records. */
  record CorrelationTarget(String commandId, String orderId) {}

  /** Parsed observer inputs used to establish the event correlation boundary. */
  record ObservationArguments(
      SourceCursor source,
      CorrelationTarget target,
      Duration timeout,
      String commandsBefore) {
    static Duration remaining(long deadline) {
      final long nanos = deadline - System.nanoTime();
      if (nanos <= 0L) {
        throw new IllegalStateException(
            "The Kafka command and event observation deadline expired");
      }
      return Duration.ofNanos(nanos);
    }

    static void requireCommandBoundary(KafkaObservationSession.TopicEndPositions positions,
        MatchingTopologyProfile profile) {
      if (positions == null || !"matching.commands".equals(positions.topic())) {
        throw new IllegalArgumentException("command boundary must describe matching.commands");
      }
      if (positions.partitions().size() != profile.partitionCount()) {
        throw new IllegalArgumentException(
            "command boundary partition count differs from the selected topology profile");
      }
    }

    /**
     * Parses bounded partition/offset/deadline inputs and canonical correlation UUIDs.
     *
     * @param args command-line name/value pairs
     * @return validated observation boundaries
     * @throws IllegalArgumentException when required inputs are missing, invalid or duplicated
     */
    static ObservationArguments parse(String[] args) {
      final Map<String, String> values = argumentValues(args);
      final MatchingTopologyProfile profile = KafkaObservationServerMain.selectedProfile(values);
      final int partition = rangedInt(values, "--partition", 0, profile.partitionCount() - 1);
      final long startOffset = nonNegativeLong(values, "--start-offset");
      final int timeoutSeconds = rangedInt(values, "--timeout-seconds", 1, 300);
      final String commandId = uuid(values, "--command-id");
      final String orderId = uuid(values, "--order-id");
      return new ObservationArguments(
          new SourceCursor(
              required(values, "--bootstrap"),
              required(values, "--topic"),
              partition,
              startOffset,
              profile),
          new CorrelationTarget(commandId, orderId),
          Duration.ofSeconds(timeoutSeconds),
          values.containsKey("--commands-before")
              ? required(values, "--commands-before") : null);
    }

    private static Map<String, String> argumentValues(String[] args) {
      if (args.length % 2 != 0) {
        throw new IllegalArgumentException(
            "matching event observer arguments must be name/value pairs");
      }
      final Map<String, String> values = new HashMap<>();
      for (int index = 0; index < args.length; index += 2) {
        final String name = args[index];
        if (!name.startsWith("--")) {
          throw new IllegalArgumentException(
              "unexpected matching event observer argument: " + name);
        }
        if (values.put(name, args[index + 1]) != null) {
          throw new IllegalArgumentException("duplicate matching event observer argument: " + name);
        }
      }
      return values;
    }

    private static String required(Map<String, String> values, String name) {
      final String value = values.get(name);
      if (value == null || value.isBlank()) {
        throw new IllegalArgumentException(name + " is required");
      }
      return value;
    }

    private static String uuid(Map<String, String> values, String name) {
      final String value = required(values, name);
      UUID.fromString(value);
      return value;
    }

    private static int rangedInt(
        Map<String, String> values, String name, int minimum, int maximum) {
      final int value = parseInt(required(values, name), name);
      if (value < minimum || value > maximum) {
        throw new IllegalArgumentException(
            name + " must be between " + minimum + " and " + maximum);
      }
      return value;
    }

    private static long nonNegativeLong(Map<String, String> values, String name) {
      final long value = parseLong(required(values, name), name);
      if (value < 0) {
        throw new IllegalArgumentException(name + " must be non-negative");
      }
      return value;
    }

    private static int parseInt(String value, String name) {
      try {
        return Integer.parseInt(value);
      } catch (NumberFormatException invalid) {
        throw new IllegalArgumentException(name + " must be an integer", invalid);
      }
    }

    private static long parseLong(String value, String name) {
      try {
        return Long.parseLong(value);
      } catch (NumberFormatException invalid) {
        throw new IllegalArgumentException(name + " must be an integer", invalid);
      }
    }
  }
}
