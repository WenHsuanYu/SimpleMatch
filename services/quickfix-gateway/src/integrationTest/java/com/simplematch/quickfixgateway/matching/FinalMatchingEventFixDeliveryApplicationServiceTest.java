package com.simplematch.quickfixgateway.matching;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import com.simplematch.config.SimpleMatchUuids;
import com.simplematch.config.delivery.KafkaMatchingReadCursor;
import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventKey;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.proto.v1.ArtifactIdentity;
import com.simplematch.proto.v1.Side;
import com.simplematch.proto.v1.VenueInstrument;
import com.simplematch.proto.v1.matching.MatchingEvent;
import com.simplematch.proto.v1.matching.MatchingEventType;
import com.simplematch.proto.v1.matching.TradeExecuted;
import com.simplematch.proto.v1.matching.TradeLeg;
import com.simplematch.proto.v1.matching.TradeLegState;
import com.simplematch.quickfixgateway.domain.OrderSide;
import com.simplematch.quickfixgateway.domain.OrderType;
import com.simplematch.quickfixgateway.domain.TimeInForce;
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
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.jdbc.JdbcTestUtils;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.transaction.support.TransactionTemplate;
import quickfix.SessionID;

/** Verifies one Gateway transaction owns final-event inbox, dual delivery intents, and progress. */
@EmbeddedKafka(partitions = 5)
class FinalMatchingEventFixDeliveryApplicationServiceTest {
  private static final ArtifactIdentity ARTIFACT =
      ArtifactIdentity.newBuilder()
          .setTradingDay("2026-08-11")
          .setContentSha256("559b20a59b27576d983eb1b45737f9714c9a3b21f44c2bfb119cf0190f12a2e2")
          .build();
  private static final Clock CLOCK =
      Clock.fixed(Instant.parse("2026-08-11T00:00:00Z"), ZoneOffset.UTC);
  private static final String COMMAND_ID = "0198a001-0000-7000-8000-000000000001";
  private static final UUID COMMAND_UUID = UUID.fromString(COMMAND_ID);
  private static final String TRADE_ID = MatchingEventKey.hex(COMMAND_UUID, 0);
  private static final String MAKER_ORDER_ID = "0198a001-0000-7000-8000-000000000011";
  private static final String TAKER_ORDER_ID = "0198a001-0000-7000-8000-000000000012";
  private static final String MAKER_ACCOUNT_ID = "0198a001-0000-7000-8000-0000000000aa";
  private static final String TAKER_ACCOUNT_ID = "0198a001-0000-7000-8000-0000000000bb";

  private JdbcTemplate jdbcTemplate;
  private JdbcFixDeliveryStore store;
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
    jdbcTemplate = new JdbcTemplate(dataSource);
    transactions = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
    store = new JdbcFixDeliveryStore(
        jdbcTemplate, transactions, MatchingTopologyProfile.FIVE_PARTITIONS);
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
        "isolation.level", "read_committed", "auto.offset.reset", "none"),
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
  void storesOneInboxRowAndMakerTakerIntentsBeforeAdvancingProgress() throws Exception {
    final MatchingEventDeliveryService service = service(completeRegistry());

    assertThat(persist(service, tradeEnvelope(1_000_000L)))
        .isEqualTo(DeliveryOutcome.APPLIED);

    assertThat(count("matching_event_inbox")).isEqualTo(1);
    assertThat(count("fix_delivery_intents")).isEqualTo(2);
    assertThat(
            jdbcTemplate.queryForObject(
                "SELECT last_processed_offset FROM quickfix_gateway.matching_consumer_progress "
                    + "WHERE consumer_name = 'quickfix-final-matching-events' AND partition_id = 0",
                Long.class))
        .isEqualTo(0L);
    assertThat(store.findPending(10))
        .extracting(intent -> intent.report().executionId())
        .containsExactly(TRADE_ID + "-maker", TRADE_ID + "-taker");
    assertThat(store.findPending(10))
        .allSatisfy(
            intent -> {
              assertThat(intent.report().executionType()).isEqualTo('F');
              assertThat(intent.report().orderStatus()).isEqualTo('2');
            });
  }

  @DisplayName("Partial trade intents use the FIX trade execution type and partial status")
  @Test
  void partialTradeIntentsUsePartialFillExecutionTypeAndStatus() throws Exception {
    final MatchingEventDeliveryService service = service(completeRegistry());

    assertThat(
            persist(
                service,
                tradeEnvelope(
                    1_000_000L,
                    MAKER_ORDER_ID,
                    TAKER_ORDER_ID,
                    TradeLegState.TRADE_LEG_STATE_PARTIALLY_FILLED)))
        .isEqualTo(DeliveryOutcome.APPLIED);

    assertThat(store.findPending(10))
        .allSatisfy(
            intent -> {
              assertThat(intent.report().executionType()).isEqualTo('F');
              assertThat(intent.report().orderStatus()).isEqualTo('1');
            });
  }

  @Test
  void storesFixOrderIdsAtTheMaximumClientOrderIdBoundary() throws Exception {
    final String makerClientOrderId = "M".repeat(64);
    final String takerClientOrderId = "T".repeat(64);
    final String makerFixOrderId = "O-" + makerClientOrderId;
    final String takerFixOrderId = "O-" + takerClientOrderId;
    final WalRecord makerRecord =
        walRecord(makerFixOrderId, makerClientOrderId, MAKER_ACCOUNT_ID);
    final WalRecord takerRecord =
        walRecord(takerFixOrderId, takerClientOrderId, TAKER_ACCOUNT_ID, OrderSide.BUY);
    final OrderSessionRegistry registry = new OrderSessionRegistry();
    final SessionID sessionId = new SessionID("FIX.4.4", "XTAI", "T123401");
    registry.registerAcceptedOrder(
        makerRecord.recordId(), sessionId, makerRecord, 'A');
    registry.registerAcceptedOrder(
        takerRecord.recordId(), sessionId, takerRecord, 'A');

    final MatchingEventDeliveryService service = service(registry);
    assertThat(
            persist(
                service,
                tradeEnvelope(
                    1_000_000L,
                    makerRecord.recordId(),
                    takerRecord.recordId())))
        .isEqualTo(DeliveryOutcome.APPLIED);

    assertThat(
            jdbcTemplate.queryForList(
                "SELECT order_id FROM quickfix_gateway.fix_delivery_intents ORDER BY order_id",
                String.class))
        .containsExactly(makerFixOrderId, takerFixOrderId);
  }

  @Test
  void missingRecipientSessionRollsBackTheClaimedInbox() throws Exception {
    final OrderSessionRegistry incompleteRegistry = new OrderSessionRegistry();
    register(incompleteRegistry, walRecord(MAKER_ORDER_ID, "M-1", MAKER_ACCOUNT_ID, OrderSide.SELL));
    final MatchingEventDeliveryService service = service(incompleteRegistry);

    assertThatThrownBy(() -> persist(service, tradeEnvelope(1_000_000L)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("no owning FIX session");

    assertThat(count("matching_event_inbox")).isZero();
    assertThat(count("fix_delivery_intents")).isZero();
    assertThat(store.loadCommittedOffsets()).isEmpty();
  }

  private MatchingEventDeliveryService service(OrderSessionRegistry registry) {
    return new MatchingEventDeliveryService(
        store, new FixDeliveryPlanner(registry), CLOCK);
  }

  private DeliveryOutcome persist(
      MatchingEventDeliveryService service,
      FinalMatchingEventEnvelope envelope) throws Exception {
    producer.send(new ProducerRecord<>(topic, 0, envelope.eventIdBytes(), envelope.rawValue()))
        .get(10, TimeUnit.SECONDS);
    final var record = KafkaTestUtils.getSingleRecord(consumer, topic, Duration.ofSeconds(15));
    final var position = cursor.positionFor(consumer, record);
    final var received =
        ProtobufMatchingEventDecoder.fromEnvelope(FinalMatchingEventEnvelope.parse(record.value()));
    return transactions.execute(status -> service.persistEvent(received, position));
  }

  private OrderSessionRegistry completeRegistry() {
    final OrderSessionRegistry registry = new OrderSessionRegistry();
    register(registry, walRecord(MAKER_ORDER_ID, "M-1", MAKER_ACCOUNT_ID, OrderSide.SELL));
    register(registry, walRecord(TAKER_ORDER_ID, "T-1", TAKER_ACCOUNT_ID, OrderSide.BUY));
    return registry;
  }

  private void register(OrderSessionRegistry registry, WalRecord record) {
    registry.registerAcceptedOrder(
        record.orderReference().orderId(),
        new SessionID("FIX.4.4", "XTAI", "T123401"),
        record,
        'A');
  }

  private WalRecord walRecord(String orderId, String clientOrderId, String accountId) {
    return walRecord(orderId, clientOrderId, accountId, OrderSide.SELL);
  }

  private WalRecord walRecord(
      String orderId, String clientOrderId, String accountId, OrderSide side) {
    return new WalRecord(
        new WalMetadata(
            SimpleMatchUuids.uuidV7().toString(),
            1L,
            "quickfix-gateway"),
        new FixSessionIdentity("T123401", "XTAI", "FIX.4.4:XTAI->T123401"),
        new WalOrderReference(orderId, clientOrderId, "", accountId, "1234"),
        new WalCommand.NewOrder(
            new WalOrderTerms(
                "2330",
                side,
                "100",
                "100",
                OrderType.LIMIT,
                TimeInForce.ROD)));
  }

  private int count(String table) {
    return JdbcTestUtils.countRowsInTable(jdbcTemplate, "quickfix_gateway." + table);
  }

  private FinalMatchingEventEnvelope tradeEnvelope(long priceUnits) throws Exception {
    return tradeEnvelope(priceUnits, MAKER_ORDER_ID, TAKER_ORDER_ID);
  }

  private FinalMatchingEventEnvelope tradeEnvelope(
      long priceUnits, String makerOrderId, String takerOrderId) throws Exception {
    return tradeEnvelope(
        priceUnits, makerOrderId, takerOrderId, TradeLegState.TRADE_LEG_STATE_FILLED);
  }

  private FinalMatchingEventEnvelope tradeEnvelope(
      long priceUnits,
      String makerOrderId,
      String takerOrderId,
      TradeLegState resultingState)
      throws Exception {
    final long quantityShares =
        resultingState == TradeLegState.TRADE_LEG_STATE_FILLED ? 100L : 40L;
    final TradeLeg maker = leg(makerOrderId, MAKER_ACCOUNT_ID, Side.SIDE_SELL, resultingState);
    final TradeLeg taker = leg(takerOrderId, TAKER_ACCOUNT_ID, Side.SIDE_BUY, resultingState);
    return FinalMatchingEventEnvelope.parse(
        MatchingEvent.newBuilder()
            .setSchemaVersion(1)
            .setEventId(
                ByteString.copyFrom(
                    MatchingEventKey.encode(COMMAND_UUID, 0)))
            .setTradingSessionId("2026-08-11-regular")
            .setPartitionId(0)
            .setSourceCommandId(COMMAND_ID)
            .setSourceInputOffset(42L)
            .setOutputIndex(0)
            .setArtifactIdentity(ARTIFACT)
            .setRoutingAlgorithmVersion("stable-least-loaded-v1")
            .setEventType(MatchingEventType.MATCHING_EVENT_TYPE_TRADE_EXECUTED)
            .setTradeExecuted(
                TradeExecuted.newBuilder()
                    .setInstrument(
                        VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2330"))
                    .setAggressorSide(Side.SIDE_BUY)
                    .setQuantityShares(quantityShares)
                    .setPriceUnits(priceUnits)
                    .setExecutedAtUnixMs(1_786_410_000_123L)
                    .setMaker(maker)
                    .setTaker(taker))
            .build()
            .toByteArray());
  }

  private TradeLeg leg(
      String orderId, String accountId, Side side, TradeLegState resultingState) {
    final long cumulativeQuantityShares =
        resultingState == TradeLegState.TRADE_LEG_STATE_FILLED ? 100L : 40L;
    return TradeLeg.newBuilder()
        .setOrderId(orderId)
        .setAccountId(accountId)
        .setSide(side)
        .setAveragePriceUnits(1_000_000L)
        .setCumulativeQuantityShares(cumulativeQuantityShares)
        .setLeavesQuantityShares(100L - cumulativeQuantityShares)
        .setResultingState(resultingState)
        .build();
  }
}
