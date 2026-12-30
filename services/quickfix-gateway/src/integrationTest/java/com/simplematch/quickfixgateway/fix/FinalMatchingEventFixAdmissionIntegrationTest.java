package com.simplematch.quickfixgateway.fix;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import com.simplematch.config.delivery.KafkaMatchingReadCursor;
import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventKey;
import com.simplematch.contracts.v2.VenueMic;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.proto.v1.ArtifactIdentity;
import com.simplematch.proto.v1.Side;
import com.simplematch.proto.v1.VenueInstrument;
import com.simplematch.proto.v1.matching.MatchingEvent;
import com.simplematch.proto.v1.matching.MatchingEventType;
import com.simplematch.proto.v1.matching.OrderRested;
import com.simplematch.quickfixgateway.kafka.ProtobufMatchingEventDecoder;
import com.simplematch.quickfixgateway.matching.MatchingEventDeliveryService;
import com.simplematch.quickfixgateway.matching.MatchingEventDeliveryHandler;
import com.simplematch.quickfixgateway.matching.DeliveryOutcome;
import com.simplematch.quickfixgateway.matching.FixDeliveryPlanner;
import com.simplematch.quickfixgateway.risk.RiskSubmissionClient;
import com.simplematch.quickfixgateway.risk.RiskSubmissionResult;
import com.simplematch.quickfixgateway.store.JdbcFixDeliveryStore;
import com.simplematch.quickfixgateway.wal.DurableIntentStore;
import com.simplematch.quickfixgateway.wal.WalRecord;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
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
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.transaction.support.TransactionTemplate;
import quickfix.Message;
import quickfix.SessionID;
import quickfix.field.Account;
import quickfix.field.ClOrdID;
import quickfix.field.HandlInst;
import quickfix.field.OrdType;
import quickfix.field.OrderQty;
import quickfix.field.Price;
import quickfix.field.Symbol;
import quickfix.field.TransactTime;
import quickfix.fix44.NewOrderSingle;

/** Verifies accepted FIX orders remain addressable by final Matching Event order identity. */
@EmbeddedKafka(partitions = 5)
class FinalMatchingEventFixAdmissionIntegrationTest {
  private static final Clock CLOCK =
      Clock.fixed(Instant.parse("2026-08-28T00:00:00Z"), ZoneOffset.UTC);
  private static final LocalDate TRADING_DAY = LocalDate.of(2026, 8, 27);
  private static final String ACCOUNT_ID = "0198a001-0000-7000-8000-0000000000aa";
  private static final String CLIENT_ORDER_ID = "FINAL-1";
  private static final SessionID SESSION_ID =
      new SessionID("FIX.4.4", "XTAI", "T123401");
  private static final ArtifactIdentity ARTIFACT =
      ArtifactIdentity.newBuilder()
          .setTradingDay(TRADING_DAY.toString())
          .setContentSha256("559b20a59b27576d983eb1b45737f9714c9a3b21f44c2bfb119cf0190f12a2e2")
          .build();
  private static final String TRADING_SESSION_ID = "2026-08-27-regular";
  private static final int PARTITION_ID = 0;
  private static final UUID SOURCE_COMMAND_ID =
      UUID.fromString("0198a001-0000-7000-8000-000000000001");
  private static final int OUTPUT_INDEX = 0;

  private DriverManagerDataSource dataSource;
  private JdbcFixDeliveryStore store;
  private TransactionTemplate transactions;
  private DurableIntentStore walAppender;

  @BeforeEach
  void setUp() {
    dataSource = PostgresTestDatabase.create("quickfix-gateway");
    Flyway.configure()
        .dataSource(dataSource)
        .schemas("quickfix_gateway")
        .defaultSchema("quickfix_gateway")
        .locations("classpath:db/migration/quickfix-gateway")
        .load()
        .migrate();
    dataSource = PostgresTestDatabase.runtime(dataSource);
    transactions = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
    store = new JdbcFixDeliveryStore(
        new JdbcTemplate(dataSource), transactions, MatchingTopologyProfile.FIVE_PARTITIONS);
    walAppender =
        new DurableIntentStore(new JdbcTemplate(dataSource), transactions, TRADING_DAY,
            VenueMic.XTAI);
  }

  @AfterEach
  void tearDown() throws Exception {
    if (walAppender != null) {
      walAppender.close();
    }
  }

  @Test
  void acceptedRiskOrderIdentityResolvesTheOwningFixSessionForFinalEvents(
      EmbeddedKafkaBroker broker) throws Exception {
    final OrderSessionRegistry registry = new OrderSessionRegistry();
    final CapturingAcceptedRiskClient risk = new CapturingAcceptedRiskClient(
        new JdbcTemplate(dataSource));
    final List<Message> admissionMessages = new ArrayList<>();
    final InboundFixMessageHandler inbound =
        QuickFixIngressTestFixture.composer(
                walAppender,
                risk,
                (sessionId, message) -> admissionMessages.add(message))
            .registry(registry)
            .clock(CLOCK)
            .build();

    inbound.handle(newOrder(), SESSION_ID);

    assertThat(risk.acceptedOrderId).isNotNull();
    assertThat(admissionMessages).hasSize(1);

    final MatchingEventDeliveryHandler finalEvents =
        new MatchingEventDeliveryService(
            store, new FixDeliveryPlanner(registry), CLOCK);
    final FinalMatchingEventEnvelope rested = restedEnvelope(risk.acceptedOrderId);
    final String topic = "matching.events." + UUID.randomUUID();
    broker.addTopics(new NewTopic(topic, 5, (short) 1));
    final var properties = Map.<String, Object>of(
        "bootstrap.servers", broker.getBrokersAsString());
    final var cursor =
        new KafkaMatchingReadCursor(
            properties,
            new KafkaMatchingReadCursor.SourceTopic(topic, 5),
            store::pinAndLoadPartitions);
    final DeliveryOutcome outcome;
    try (var consumer = new KafkaConsumer<>(Map.of(
        "bootstrap.servers", broker.getBrokersAsString(), "enable.auto.commit", false,
        "isolation.level", "read_committed", "auto.offset.reset", "none"),
        new ByteArrayDeserializer(), new ByteArrayDeserializer());
        var producer = new KafkaProducer<>(properties,
            new ByteArraySerializer(), new ByteArraySerializer())) {
      consumer.assign(List.of(new TopicPartition(topic, 0)));
      cursor.onPartitionsAssigned(consumer, consumer.assignment());
      producer.send(new ProducerRecord<>(topic, 0, rested.eventIdBytes(), rested.rawValue()))
          .get(10, TimeUnit.SECONDS);
      final var record = KafkaTestUtils.getSingleRecord(consumer, topic, Duration.ofSeconds(15));
      final var position = cursor.positionFor(consumer, record);
      final var received =
          ProtobufMatchingEventDecoder.fromEnvelope(FinalMatchingEventEnvelope.parse(record.value()));
      outcome = transactions.execute(ignored -> finalEvents.persistEvent(received, position));
    }

    assertThat(outcome).isEqualTo(DeliveryOutcome.APPLIED);
    assertThat(store.findPending(10))
        .singleElement()
        .satisfies(
            intent -> {
              assertThat(intent.recipient().sessionId()).isEqualTo(SESSION_ID);
              assertThat(intent.recipient().order().clientOrderId().value())
                  .isEqualTo(CLIENT_ORDER_ID);
              assertThat(intent.recipient().orderId().toString())
                  .isEqualTo(risk.acceptedOrderId);
            });
  }

  private NewOrderSingle newOrder() {
    final NewOrderSingle order = new NewOrderSingle();
    order.getHeader().setString(50, "1234");
    order.setString(ClOrdID.FIELD, CLIENT_ORDER_ID);
    order.setString(Symbol.FIELD, "2330");
    order.setChar(quickfix.field.Side.FIELD, '1');
    order.setString(OrderQty.FIELD, "100");
    order.setChar(OrdType.FIELD, '2');
    order.setString(Price.FIELD, "100");
    order.setChar(HandlInst.FIELD, '1');
    order.setString(TransactTime.FIELD, "20260828-00:00:00.000");
    order.setString(Account.FIELD, ACCOUNT_ID);
    return order;
  }

  private FinalMatchingEventEnvelope restedEnvelope(String orderId) throws Exception {
    return FinalMatchingEventEnvelope.parse(
        MatchingEvent.newBuilder()
            .setSchemaVersion(1)
            .setEventId(
                ByteString.copyFrom(
                    MatchingEventKey.encode(SOURCE_COMMAND_ID, OUTPUT_INDEX)))
            .setTradingSessionId(TRADING_SESSION_ID)
            .setPartitionId(PARTITION_ID)
            .setSourceCommandId(SOURCE_COMMAND_ID.toString())
            .setSourceInputOffset(42L)
            .setOutputIndex(OUTPUT_INDEX)
            .setArtifactIdentity(ARTIFACT)
            .setRoutingAlgorithmVersion("stable-least-loaded-v1")
            .setEventType(MatchingEventType.MATCHING_EVENT_TYPE_ORDER_RESTED)
            .setOrderRested(
                OrderRested.newBuilder()
                    .setOrderId(orderId)
                    .setAccountId(ACCOUNT_ID)
                    .setInstrument(
                        VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2330"))
                    .setSide(Side.SIDE_BUY)
                    .setLeavesQuantityShares(100L)
                    .setRestingPriceUnits(1_000_000L))
            .build()
            .toByteArray());
  }

  private static final class CapturingAcceptedRiskClient implements RiskSubmissionClient {
    private final JdbcTemplate jdbc;
    private String acceptedOrderId;

    private CapturingAcceptedRiskClient(JdbcTemplate jdbc) {
      this.jdbc = jdbc;
    }

    @Override
    public RiskSubmissionResult submitNewOrder(WalRecord command) {
      final String canonicalOrderId = command.recordId();
      assertThat(org.springframework.transaction.support.TransactionSynchronizationManager
          .isActualTransactionActive()).isFalse();
      assertThat(jdbc.queryForObject(
          """
          SELECT state FROM quickfix_gateway.fix_command_intents
          WHERE command_id = ? AND canonical_order_id = ?
          """, String.class, UUID.fromString(command.recordId()),
          UUID.fromString(canonicalOrderId))).isEqualTo("UNKNOWN");
      acceptedOrderId = canonicalOrderId;
      return new RiskSubmissionResult(acceptedOrderId, RiskSubmissionResult.Outcome.ACCEPTED, "", "");
    }

    @Override
    public RiskSubmissionResult submitCancel(WalRecord command, String targetOrderId) {
      return new RiskSubmissionResult(
          targetOrderId, RiskSubmissionResult.Outcome.ACCEPTED, "", "");
    }
  }
}
