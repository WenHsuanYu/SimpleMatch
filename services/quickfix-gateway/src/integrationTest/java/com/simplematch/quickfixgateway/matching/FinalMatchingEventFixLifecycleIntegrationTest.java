package com.simplematch.quickfixgateway.matching;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import com.simplematch.config.SimpleMatchUuids;
import com.simplematch.config.delivery.KafkaMatchingReadCursor;
import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventKey;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.proto.v1.ArtifactIdentity;
import com.simplematch.proto.v1.CancellationReason;
import com.simplematch.proto.v1.Side;
import com.simplematch.proto.v1.VenueInstrument;
import com.simplematch.proto.v1.matching.MatchingEvent;
import com.simplematch.proto.v1.matching.MatchingEventType;
import com.simplematch.proto.v1.matching.OrderRested;
import com.simplematch.proto.v1.matching.OrderTerminal;
import com.simplematch.quickfixgateway.domain.OrderSide;
import com.simplematch.quickfixgateway.domain.OrderType;
import com.simplematch.quickfixgateway.domain.TimeInForce;
import com.simplematch.quickfixgateway.fix.FixDeliveryIntent;
import com.simplematch.quickfixgateway.fix.OrderSessionRegistry;
import com.simplematch.quickfixgateway.kafka.ProtobufMatchingEventDecoder;
import com.simplematch.quickfixgateway.store.JdbcFixDeliveryStore;
import com.simplematch.quickfixgateway.wal.FixSessionIdentity;
import com.simplematch.quickfixgateway.wal.WalCommand;
import com.simplematch.quickfixgateway.wal.WalMetadata;
import com.simplematch.quickfixgateway.wal.WalOrderReference;
import com.simplematch.quickfixgateway.wal.WalOrderTerms;
import com.simplematch.quickfixgateway.wal.WalRecord;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.transaction.support.TransactionTemplate;
import quickfix.SessionID;

/** Verifies durable FIX lifecycle reports through the final-event application Interface. */
@EmbeddedKafka(partitions = 5)
class FinalMatchingEventFixLifecycleIntegrationTest {
  private static final Clock CLOCK =
      Clock.fixed(Instant.parse("2026-08-11T00:00:00Z"), ZoneOffset.UTC);
  private static final ArtifactIdentity ARTIFACT =
      ArtifactIdentity.newBuilder()
          .setTradingDay("2026-08-11")
          .setContentSha256("559b20a59b27576d983eb1b45737f9714c9a3b21f44c2bfb119cf0190f12a2e2")
          .build();
  private static final String TRADING_SESSION_ID = "2026-08-11-regular";
  private static final int PARTITION_ID = 0;
  private static final UUID SOURCE_COMMAND_ID =
      UUID.fromString("0198a001-0000-7000-8000-000000000001");
  private static final String ACCOUNT_ID = "0198a001-0000-7000-8000-0000000000aa";
  private static final String IOC_ORDER_ID = "0198a001-0000-7000-8000-000000000011";
  private static final String FOK_ORDER_ID = "0198a001-0000-7000-8000-000000000012";
  private static final String ROD_ORDER_ID = "0198a001-0000-7000-8000-000000000013";
  private static final String EXPIRED_ORDER_ID = "0198a001-0000-7000-8000-000000000014";

  private JdbcFixDeliveryStore store;
  private MatchingEventDeliveryHandler handler;
  private TransactionTemplate transactions;
  private String topic;
  private KafkaMatchingReadCursor cursor;
  private KafkaConsumer<byte[], byte[]> consumer;
  private KafkaProducer<byte[], byte[]> producer;

  @BeforeEach
  void setUp(EmbeddedKafkaBroker broker) {
    final DriverManagerDataSource dataSource = PostgresTestDatabase.create("quickfix-gateway");
    Flyway.configure()
        .dataSource(dataSource)
        .schemas("quickfix_gateway")
        .defaultSchema("quickfix_gateway")
        .locations("classpath:db/migration/quickfix-gateway")
        .load()
        .migrate();
    final JdbcTemplate jdbcTemplate = new JdbcTemplate(dataSource);
    transactions = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
    store = new JdbcFixDeliveryStore(
        jdbcTemplate, transactions, MatchingTopologyProfile.FIVE_PARTITIONS);
    final OrderSessionRegistry registry = new OrderSessionRegistry();
    register(registry, IOC_ORDER_ID, TimeInForce.IOC, "IOC-1");
    register(registry, FOK_ORDER_ID, TimeInForce.FOK, "FOK-1");
    register(registry, ROD_ORDER_ID, TimeInForce.ROD, "ROD-1");
    register(registry, EXPIRED_ORDER_ID, TimeInForce.ROD, "ROD-2");
    handler =
        new MatchingEventDeliveryService(
            store, new FixDeliveryPlanner(registry), CLOCK);
    topic = "matching.events." + UUID.randomUUID();
    broker.addTopics(new NewTopic(topic, 5, (short) 1));
    final var properties = Map.<String, Object>of(
        "bootstrap.servers", broker.getBrokersAsString());
    cursor =
        new KafkaMatchingReadCursor(
            properties,
            new KafkaMatchingReadCursor.SourceTopic(topic, 5),
            store::pinAndLoadPartitions);
    consumer = new KafkaConsumer<>(Map.of(
        "bootstrap.servers", broker.getBrokersAsString(), "enable.auto.commit", false,
        "isolation.level", "read_committed", "auto.offset.reset", "none",
        "group.id", topic),
        new ByteArrayDeserializer(), new ByteArrayDeserializer());
    producer = new KafkaProducer<>(properties,
        new ByteArraySerializer(), new ByteArraySerializer());
    consumer.assign(List.of(new TopicPartition(topic, 0)));
    cursor.onPartitionsAssigned(consumer, consumer.assignment());
  }

  @AfterEach
  void closeKafka() {
    try {
      if (consumer != null) {
        consumer.close();
      }
    } finally {
      if (producer != null) {
        producer.close();
      }
    }
  }

  @Test
  void iocAndFokTerminalEventsPersistStableCanceledReportsWithExplicitReasons() throws Exception {
    final FinalMatchingEventEnvelope ioc =
        terminalEnvelope(
            new TerminalSpec(
                IOC_ORDER_ID,
                0x0a,
                42L,
                MatchingEventType.MATCHING_EVENT_TYPE_ORDER_CANCELLED,
                CancellationReason.CANCELLATION_REASON_IOC_REMAINDER,
                40L));
    final FinalMatchingEventEnvelope fok =
        terminalEnvelope(
            new TerminalSpec(
                FOK_ORDER_ID,
                0x0b,
                43L,
                MatchingEventType.MATCHING_EVENT_TYPE_ORDER_CANCELLED,
                CancellationReason.CANCELLATION_REASON_FOK_NOT_FILLED,
                100L));

    assertThat(persist(ioc)).isEqualTo(DeliveryOutcome.APPLIED);
    assertThat(persist(fok)).isEqualTo(DeliveryOutcome.APPLIED);

    final Map<UUID, FixDeliveryIntent> intents = pendingByOrder();
    assertCanceled(
        intents.get(UUID.fromString(IOC_ORDER_ID)),
        CancellationReason.CANCELLATION_REASON_IOC_REMAINDER.name(),
        40L);
    assertCanceled(
        intents.get(UUID.fromString(FOK_ORDER_ID)),
        CancellationReason.CANCELLATION_REASON_FOK_NOT_FILLED.name(),
        100L);

    final String iocExecutionId =
        intents.get(UUID.fromString(IOC_ORDER_ID)).report().executionId();
    assertThat(persist(ioc)).isEqualTo(DeliveryOutcome.DUPLICATE);
    assertThat(store.findPending(10)).hasSize(2);
    assertThat(pendingByOrder().get(UUID.fromString(IOC_ORDER_ID)).report().executionId())
        .isEqualTo(iocExecutionId);
  }

  @Test
  void restedAndExpiredEventsPersistExpectedFixLifecycleStates() throws Exception {
    assertThat(persist(restedEnvelope()))
        .isEqualTo(DeliveryOutcome.APPLIED);
    assertThat(
            persist(
                terminalEnvelope(
                    new TerminalSpec(
                        EXPIRED_ORDER_ID,
                        0x0d,
                        45L,
                        MatchingEventType.MATCHING_EVENT_TYPE_ORDER_EXPIRED,
                        CancellationReason.CANCELLATION_REASON_SESSION_EXPIRED,
                        100L))))
        .isEqualTo(DeliveryOutcome.APPLIED);

    final Map<UUID, FixDeliveryIntent> intents = pendingByOrder();
    final FixDeliveryIntent rested = intents.get(UUID.fromString(ROD_ORDER_ID));
    assertThat(rested.report().executionType()).isEqualTo('0');
    assertThat(rested.report().orderStatus()).isEqualTo('0');
    assertThat(rested.report().leavesQuantity()).isEqualTo(100L);

    final FixDeliveryIntent expired = intents.get(UUID.fromString(EXPIRED_ORDER_ID));
    assertThat(expired.report().executionType()).isEqualTo('C');
    assertThat(expired.report().orderStatus()).isEqualTo('C');
    assertThat(expired.report().text())
        .isEqualTo(CancellationReason.CANCELLATION_REASON_SESSION_EXPIRED.name());
  }

  private void assertCanceled(FixDeliveryIntent intent, String reason, long leavesQuantity) {
    assertThat(intent).isNotNull();
    assertThat(intent.report().executionType()).isEqualTo('4');
    assertThat(intent.report().orderStatus()).isEqualTo('4');
    assertThat(intent.report().lastQuantity()).isZero();
    assertThat(intent.report().leavesQuantity()).isEqualTo(leavesQuantity);
    assertThat(intent.report().text()).isEqualTo(reason);
  }

  private DeliveryOutcome persist(FinalMatchingEventEnvelope envelope)
      throws Exception {
    producer.send(new ProducerRecord<>(topic, 0, envelope.eventIdBytes(), envelope.rawValue()))
        .get(10, TimeUnit.SECONDS);
    final var record = KafkaTestUtils.getSingleRecord(consumer, topic, Duration.ofSeconds(15));
    final var position = cursor.positionFor(consumer, record);
    final var received =
        ProtobufMatchingEventDecoder.fromEnvelope(FinalMatchingEventEnvelope.parse(record.value()));
    final var outcome =
        transactions.execute(ignored -> handler.persistEvent(received, position));
    consumer.commitSync(Map.of(new TopicPartition(topic, 0),
        new OffsetAndMetadata(Math.addExact(position.offset(), 1L))));
    cursor.acknowledged(position);
    return outcome;
  }

  private Map<UUID, FixDeliveryIntent> pendingByOrder() {
    return store.findPending(10).stream()
        .collect(Collectors.toMap(intent -> intent.recipient().orderId(), Function.identity()));
  }

  private void register(
      OrderSessionRegistry registry,
      String orderId,
      TimeInForce timeInForce,
      String clientOrderId) {
    registry.registerAcceptedOrder(
        orderId,
        new SessionID("FIX.4.4", "XTAI", "T123401"),
        new WalRecord(
            new WalMetadata(
                SimpleMatchUuids.uuidV7().toString(),
                1L,
                "quickfix-gateway"),
            new FixSessionIdentity("T123401", "XTAI", "FIX.4.4:XTAI->T123401"),
            new WalOrderReference(orderId, clientOrderId, "", ACCOUNT_ID, "1234"),
            new WalCommand.NewOrder(
                new WalOrderTerms(
                    "2330", OrderSide.BUY, "100", "100", OrderType.LIMIT, timeInForce))),
        'A');
  }

  private FinalMatchingEventEnvelope restedEnvelope() throws Exception {
    return FinalMatchingEventEnvelope.parse(
        eventBase(0x0c, 44L)
            .setEventType(MatchingEventType.MATCHING_EVENT_TYPE_ORDER_RESTED)
            .setOrderRested(
                OrderRested.newBuilder()
                    .setOrderId(ROD_ORDER_ID)
                    .setAccountId(ACCOUNT_ID)
                    .setInstrument(instrument())
                    .setSide(Side.SIDE_BUY)
                    .setRestingPriceUnits(1_000_000L)
                    .setLeavesQuantityShares(100L))
            .build()
            .toByteArray());
  }

  private record TerminalSpec(
      String orderId,
      int outputIndex,
      long sourceOffset,
      MatchingEventType eventType,
      CancellationReason reason,
      long leavesQuantity) {}

  private FinalMatchingEventEnvelope terminalEnvelope(TerminalSpec spec) throws Exception {
    final OrderTerminal terminal =
        OrderTerminal.newBuilder()
            .setOrderId(spec.orderId())
            .setAccountId(ACCOUNT_ID)
            .setInstrument(instrument())
            .setSide(Side.SIDE_BUY)
            .setLeavesQuantityShares(spec.leavesQuantity())
            .setReason(spec.reason())
            .build();
    final MatchingEvent.Builder event =
        eventBase(spec.outputIndex(), spec.sourceOffset()).setEventType(spec.eventType());
    if (spec.eventType() == MatchingEventType.MATCHING_EVENT_TYPE_ORDER_CANCELLED) {
      event.setOrderCancelled(terminal);
    } else {
      event.setOrderExpired(terminal);
    }
    return FinalMatchingEventEnvelope.parse(event.build().toByteArray());
  }

  private MatchingEvent.Builder eventBase(int outputIndex, long sourceOffset) {
    return MatchingEvent.newBuilder()
        .setSchemaVersion(1)
        .setEventId(
            ByteString.copyFrom(
                MatchingEventKey.encode(SOURCE_COMMAND_ID, outputIndex)))
        .setTradingSessionId(TRADING_SESSION_ID)
        .setPartitionId(PARTITION_ID)
        .setSourceCommandId(SOURCE_COMMAND_ID.toString())
        .setSourceInputOffset(sourceOffset)
        .setOutputIndex(outputIndex)
        .setArtifactIdentity(ARTIFACT)
        .setRoutingAlgorithmVersion("stable-least-loaded-v1");
  }

  private VenueInstrument instrument() {
    return VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2330").build();
  }
}
