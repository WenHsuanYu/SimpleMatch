package com.simplematch.accountservice.kafka;

import com.simplematch.accountservice.authority.RequestId;
import com.simplematch.accountservice.authority.OrderId;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.simplematch.accountservice.authority.AccountAuthorityReader;
import com.simplematch.accountservice.authority.ReservationStatus;
import com.simplematch.accountservice.config.AccountFinalMatchingEventConsumerConfiguration;
import com.simplematch.accountservice.config.AccountServiceProperties;
import com.simplematch.accountservice.matching.MatchingEventStatus;
import com.simplematch.accountservice.matching.KafkaMatchingEventConsumer;
import com.simplematch.accountservice.matching.MatchingEventHandler;
import com.simplematch.accountservice.outbox.ProtobufAccountLifecycleEventEncoder;
import com.simplematch.accountservice.reservation.ReservationService;
import com.simplematch.accountservice.reservation.MatchingEventService;
import com.simplematch.accountservice.reservation.ReservationRequestIdentity;
import com.simplematch.accountservice.reservation.ReservationTerms;
import com.simplematch.accountservice.reservation.ReserveOperation;
import com.simplematch.accountservice.store.JdbcAccountAuthorityLifecycleWriter;
import com.simplematch.accountservice.store.JdbcAccountAuthorityReader;
import com.simplematch.accountservice.store.JdbcAccountOutboxRepository;
import com.simplematch.accountservice.store.JdbcMatchingEventInbox;
import com.simplematch.config.delivery.CriticalDeliveryController;
import com.simplematch.config.delivery.DeliveryPosition;
import com.simplematch.config.delivery.KafkaMatchingReadCursor;
import com.simplematch.config.delivery.QuarantineEvidence;
import com.simplematch.config.delivery.QuarantineStore;
import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventFixtures;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventKey;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.accountservice.authority.OrderSide;
import com.simplematch.proto.v1.Side;
import com.simplematch.proto.v1.matching.MatchingEvent;
import com.simplematch.proto.v1.matching.MatchingEventType;
import com.simplematch.proto.v1.matching.OrderRested;
import com.simplematch.proto.v1.matching.TradeLegState;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.awaitility.Awaitility;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.convert.ApplicationConversionService;
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.test.jdbc.JdbcTestUtils;
import org.springframework.transaction.support.TransactionTemplate;

/** Verifies native final-event bytes reach Account Authority's real application transaction. */
class KafkaMatchingEventConsumerTest {
  private static final Clock CLOCK =
      Clock.fixed(Instant.parse("2026-08-11T00:00:00Z"), ZoneOffset.UTC);
  private static final LocalDate TRADING_DAY = LocalDate.of(2026, 8, 11);
  private static final String EVENT_ID_HEX =
      "0198a00100007000800000000000000200000000";
  private static final byte[] EVENT_ID = HexFormat.of().parseHex(EVENT_ID_HEX);
  private static final String ACCOUNT_ID = "0198a001-0000-7000-8000-0000000000aa";
  private static final String MAKER_ORDER_ID = "0198a001-0000-7000-8000-000000000011";
  private static final String TAKER_ORDER_ID = "0198a001-0000-7000-8000-000000000012";

  private DriverManagerDataSource dataSource;
  private JdbcTemplate jdbcTemplate;
  private TransactionTemplate transactions;
  private ReservationService reservationService;

  @BeforeEach
  void setUp() {
    dataSource = PostgresTestDatabase.create("account-service");
    Flyway.configure()
        .dataSource(dataSource)
        .schemas("account_service")
        .defaultSchema("account_service")
        .locations("classpath:db/migration/account-service")
        .load()
        .migrate();
    jdbcTemplate = new JdbcTemplate(dataSource);
    transactions = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
    final var encoder = new ProtobufAccountLifecycleEventEncoder();
    final JdbcAccountAuthorityReader reader = new JdbcAccountAuthorityReader(jdbcTemplate);
    reservationService =
        new ReservationService(
            reader,
            new JdbcAccountAuthorityLifecycleWriter(
                jdbcTemplate, new JdbcAccountOutboxRepository(jdbcTemplate), encoder),
            CLOCK,
            new AccountServiceProperties(8, 2, TRADING_DAY));
    provisionNativeTradeReservations();
  }

  @Test
  @Timeout(180)
  void transactionalHistoryStartsAtDurableCursorRatherThanAheadGroupOffset() throws Exception {
    final TopicPartition partition = new TopicPartition("matching.events", 0);
    final String group = "account-final-matching-events";
    final String bootstrap = AccountMatchingTestSource.bootstrapServers();
    try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
      admin.createTopics(List.of(new NewTopic(partition.topic(), 5, (short) 1)))
          .all().get(30, TimeUnit.SECONDS);
      publishTransactionalHistory(bootstrap, partition);
      seedAheadGroupOffset(bootstrap, partition, group);
      brokerContext(bootstrap, group).run(context -> {
        assertThat(context).hasNotFailed();
        final var status = context.getBean(MatchingEventStatus.class);
        final var poison = new DeliveryPosition(partition.topic(), partition.partition(), 4L);
        Awaitility.await().atMost(Duration.ofSeconds(30))
            .until(() -> status.quarantinePosition().filter(poison::equals).isPresent());
        assertThat(status.committedOffsets()).containsEntry(0, 3L);
        assertThat(count("matching_event_inbox")).isOne();
        assertThat(appliedReservationCount()).isEqualTo(2);
        assertThat(context.getBean(JdbcMatchingEventInbox.class)
            .loadLastProcessedOffsets()).containsEntry(0, 2L);
        assertThat(admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
            .get(10, TimeUnit.SECONDS).get(partition).offset()).isEqualTo(3L);
        final var healthy = new TopicPartition(partition.topic(), 1);
        publishRestedOnHealthyPartition(bootstrap, healthy);
        Awaitility.await().atMost(Duration.ofSeconds(30))
            .until(() -> status.committedOffsets().getOrDefault(1, -1L) == 1L);
        assertThat(status.quarantinePosition()).contains(poison);
        assertThat(count("matching_event_inbox")).isEqualTo(2);
        assertThat(context.getBean(JdbcMatchingEventInbox.class)
            .loadLastProcessedOffsets()).containsExactlyInAnyOrderEntriesOf(Map.of(0, 2L, 1, 0L));
        assertThat(admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
            .get(10, TimeUnit.SECONDS).get(healthy).offset()).isEqualTo(1L);
      });
    }
  }

  private void publishRestedOnHealthyPartition(String bootstrap, TopicPartition partition)
      throws Exception {
    final var trade = MatchingEvent.parseFrom(nativeTradePayload());
    final UUID command = UUID.randomUUID();
    final byte[] eventId = MatchingEventKey.encode(command, 0);
    final var event = trade.toBuilder()
        .setPartitionId(partition.partition())
        .setSourceCommandId(command.toString())
        .setOutputIndex(0)
        .setEventId(ByteString.copyFrom(eventId))
        .setEventType(MatchingEventType.MATCHING_EVENT_TYPE_ORDER_RESTED)
        .setOrderRested(OrderRested.newBuilder()
            .setOrderId(UUID.randomUUID().toString())
            .setAccountId(ACCOUNT_ID)
            .setInstrument(trade.getTradeExecuted().getInstrument())
            .setSide(Side.SIDE_BUY)
            .setRestingPriceUnits(1_000_000L)
            .setLeavesQuantityShares(100L))
        .build();
    try (var producer = new KafkaProducer<>(Map.of("bootstrap.servers", bootstrap),
        new ByteArraySerializer(), new ByteArraySerializer())) {
      producer.send(new ProducerRecord<>(partition.topic(), partition.partition(),
          eventId, event.toByteArray())).get(10, TimeUnit.SECONDS);
    }
  }

  private void publishTransactionalHistory(String bootstrap, TopicPartition partition)
      throws Exception {
    try (var producer = new KafkaProducer<byte[], byte[]>(Map.of(
        "bootstrap.servers", bootstrap,
        "transactional.id", "account-visible-history"), new ByteArraySerializer(),
        new ByteArraySerializer())) {
      producer.initTransactions();
      producer.beginTransaction();
      assertThat(producer.send(new ProducerRecord<>(
          partition.topic(), partition.partition(), new byte[32], new byte[] {1}))
          .get(10, TimeUnit.SECONDS).offset()).isZero();
      producer.abortTransaction();
      producer.beginTransaction();
      assertThat(producer.send(new ProducerRecord<>(
          partition.topic(), partition.partition(), EVENT_ID, nativeTradePayload()))
          .get(10, TimeUnit.SECONDS).offset()).isEqualTo(2L);
      producer.commitTransaction();
      producer.beginTransaction();
      assertThat(producer.send(new ProducerRecord<>(
          partition.topic(), partition.partition(), new byte[32], new byte[] {1}))
          .get(10, TimeUnit.SECONDS).offset()).isEqualTo(4L);
      producer.commitTransaction();
    }
  }

  private static void seedAheadGroupOffset(String bootstrap, TopicPartition partition,
      String group) {
    try (var consumer = new KafkaConsumer<byte[], byte[]>(Map.of(
        "bootstrap.servers", bootstrap, "group.id", group, "enable.auto.commit", false,
        "isolation.level", "read_committed"), new ByteArrayDeserializer(),
        new ByteArrayDeserializer())) {
      consumer.assign(List.of(partition));
      Awaitility.await().atMost(Duration.ofSeconds(20))
          .until(() -> consumer.endOffsets(List.of(partition)).get(partition) == 6L);
      consumer.commitSync(Map.of(partition, new OffsetAndMetadata(4L)));
    }
  }

  private ApplicationContextRunner brokerContext(String bootstrap, String group) {
    return new ApplicationContextRunner()
        .withInitializer(context -> context.getBeanFactory()
            .setConversionService(ApplicationConversionService.getSharedInstance()))
        .withConfiguration(AutoConfigurations.of(KafkaAutoConfiguration.class))
        .withUserConfiguration(AccountFinalMatchingEventConsumerConfiguration.class)
        .withPropertyValues(
            "spring.kafka.bootstrap-servers=" + bootstrap,
            "spring.kafka.consumer.group-id=" + group,
            "spring.kafka.consumer.auto-offset-reset=earliest",
            "spring.kafka.consumer.enable-auto-commit=false",
            "spring.kafka.consumer.value-deserializer="
                + "org.apache.kafka.common.serialization.ByteArrayDeserializer",
            "spring.kafka.consumer.properties.isolation.level=read_committed",
            "spring.kafka.listener.ack-mode=manual_immediate",
            "simplematch.account-service.trading-day=" + TRADING_DAY,
            "simplematch.account-service.final-matching-events.enabled=true",
            "simplematch.account-service.final-matching-events.maximum-attempts=1",
            "simplematch.matching.topology-profile=FIVE_PARTITIONS")
        .withBean(JdbcTemplate.class, () -> jdbcTemplate)
        .withBean(AccountAuthorityReader.class, () -> new JdbcAccountAuthorityReader(jdbcTemplate))
        .withBean(Clock.class, () -> CLOCK)
        .withBean(JdbcMatchingEventInbox.class,
            () -> new JdbcMatchingEventInbox(
                jdbcTemplate, transactions, MatchingTopologyProfile.FIVE_PARTITIONS))
        .withBean(MatchingEventHandler.class, this::realHandler);
  }

  @Test
  void nativeTradeAppliesBothReservationsBeforeKafkaCommit() throws Exception {
    try (var source = matchingSource()) {
      final var record = source.read(EVENT_ID, nativeTradePayload());
      final var matchingConsumer = new KafkaMatchingEventConsumer(
          realHandler(), controller(new RecordingQuarantineStore(), 2),
          new MatchingEventStatus(), source.cursor());
      final var acknowledgment = mock(Acknowledgment.class);
      doAnswer(ignored -> {
        assertThat(count("matching_event_inbox")).isOne();
        assertThat(new JdbcMatchingEventInbox(
            jdbcTemplate, transactions, MatchingTopologyProfile.FIVE_PARTITIONS)
            .loadLastProcessedOffsets()).containsEntry(0, record.offset());
        source.consumer().commitSync(Map.of(new TopicPartition(record.topic(), 0),
            new OffsetAndMetadata(record.offset() + 1)));
        return null;
      }).when(acknowledgment).acknowledge();
      matchingConsumer.onMatchingEvent(record, acknowledgment, source.consumer());
      verify(acknowledgment).acknowledge();
      assertThat(appliedReservationCount()).isEqualTo(2);
    }
  }

  @Test
  void restoredQuarantineStopsDeliveryBeforeAccountTransaction() throws Exception {
    try (var source = matchingSource()) {
      final var record = source.read(EVENT_ID, nativeTradePayload());
      final var controller = controller(new RecordingQuarantineStore(), 2);
      final var blocked = new DeliveryPosition(record.topic(), 0, record.offset());
      controller.restoreQuarantines(List.of(blocked));
      final var status = new MatchingEventStatus();
      status.recordQuarantined(blocked);
      final var acknowledgment = mock(Acknowledgment.class);
      final var matchingConsumer = new KafkaMatchingEventConsumer(
          realHandler(), controller, status, source.cursor());
      matchingConsumer.onMatchingEvent(record, acknowledgment, source.consumer());
      final var partition = new TopicPartition(record.topic(), 0);
      assertThat(source.consumer().position(partition)).isEqualTo(record.offset());
      assertThat(source.consumer().paused()).contains(partition);
      verify(acknowledgment, never()).acknowledge();
      assertThat(count("matching_event_inbox")).isZero();
      assertThat(new JdbcMatchingEventInbox(
          jdbcTemplate, transactions, MatchingTopologyProfile.FIVE_PARTITIONS)
          .loadLastProcessedOffsets()).isEmpty();
      assertThat(appliedReservationCount()).isZero();
    }
  }

  @Test
  void rejectsMatchingStateThatDisagreesWithAppliedReservation() throws Exception {
    try (var source = matchingSource()) {
      final var quarantines = new RecordingQuarantineStore();
      final var acknowledgment = mock(Acknowledgment.class);
      final var status = new MatchingEventStatus();
      final var matchingConsumer = new KafkaMatchingEventConsumer(
          realHandler(), controller(quarantines, 2), status, source.cursor());
      final var record = source.read(EVENT_ID, partialMakerPayload());
      final var partition = new TopicPartition(record.topic(), 0);
      matchingConsumer.onMatchingEvent(record, acknowledgment, source.consumer());
      assertThat(source.consumer().position(partition)).isEqualTo(record.offset());
      assertThat(status.oldestUnprocessedAgeMillis(Map.of(0, 0L))).containsKey(0);
      final var retried = source.readNext();
      assertThat(retried.offset()).isEqualTo(record.offset());
      assertThat(source.consumer().position(partition)).isEqualTo(record.offset() + 1);
      matchingConsumer.onMatchingEvent(retried, acknowledgment, source.consumer());
      assertThat(source.consumer().position(partition)).isEqualTo(record.offset());
      assertThat(source.consumer().paused()).contains(partition);
      verify(acknowledgment, never()).acknowledge();
      assertThat(count("matching_event_inbox")).isZero();
      assertThat(new JdbcMatchingEventInbox(
          jdbcTemplate, transactions, MatchingTopologyProfile.FIVE_PARTITIONS)
          .loadLastProcessedOffsets()).isEmpty();
      assertThat(count("outbox")).isEqualTo(4);
      assertThat(quarantines.evidence).hasSize(1);
    }
  }

  @Test
  void quarantinesWhenTheKafkaKeyDisagreesWithNativePayloadIdentity() throws Exception {
    try (var source = matchingSource()) {
      final var quarantines = new RecordingQuarantineStore();
      final var acknowledgment = mock(Acknowledgment.class);
      final var matchingConsumer = new KafkaMatchingEventConsumer(
          realHandler(), controller(quarantines, 2), new MatchingEventStatus(), source.cursor());
      final var record = source.read(new byte[32], nativeTradePayload());
      final var partition = new TopicPartition(record.topic(), 0);
      matchingConsumer.onMatchingEvent(record, acknowledgment, source.consumer());
      assertThat(source.consumer().position(partition)).isEqualTo(record.offset());
      matchingConsumer.onMatchingEvent(record, acknowledgment, source.consumer());
      assertThat(source.consumer().paused()).contains(partition);
      verify(acknowledgment, never()).acknowledge();
      assertThat(count("matching_event_inbox")).isZero();
      assertThat(quarantines.evidence).singleElement()
          .satisfies(evidence -> assertThat(evidence.record().eventId()).isEqualTo(EVENT_ID_HEX));
    }
  }

  private AccountMatchingTestSource matchingSource() throws Exception {
    return new AccountMatchingTestSource(
        new JdbcMatchingEventInbox(
            jdbcTemplate, transactions, MatchingTopologyProfile.FIVE_PARTITIONS)::pinAndLoadPartitions);
  }

  private MatchingEventHandler realHandler() {
    final JdbcAccountAuthorityReader reader = new JdbcAccountAuthorityReader(jdbcTemplate);
    final MatchingEventService service =
        new MatchingEventService(
            new JdbcMatchingEventInbox(
                jdbcTemplate, transactions, MatchingTopologyProfile.FIVE_PARTITIONS),
            reader, reservationService, CLOCK);
    return (command, position) ->
        transactions.execute(status -> service.applyVerified(command, position));
  }

  private void provisionNativeTradeReservations() {
    transactions.executeWithoutResult(
        ignored -> {
          reservationService.provisionLimit(ACCOUNT_ID, TRADING_DAY, new BigDecimal("100000"));
          reservationService.provisionPosition(ACCOUNT_ID, "2330", 100L);
          reservationService.reserve(reserve(MAKER_ORDER_ID, OrderSide.SELL));
          reservationService.reserve(reserve(TAKER_ORDER_ID, OrderSide.BUY));
        });
  }

  private ReserveOperation reserve(String orderId, OrderSide side) {
    return new ReserveOperation(
        new ReservationRequestIdentity(
            new RequestId(orderId),
            new OrderId(orderId),
            new ReservationRequestIdentity.AccountId(ACCOUNT_ID)),
        new ReservationTerms(
            new ReservationTerms.InstrumentSymbol("2330"),
            new ReservationTerms.VenueMic("XTAI"),
            side,
            new ReservationTerms.ReservationQuantity(100),
            new ReservationTerms.LimitPrice(new BigDecimal("100"))),
        TRADING_DAY);
  }

  private CriticalDeliveryController controller(
      RecordingQuarantineStore quarantines, int attempts) {
    return new CriticalDeliveryController(
        new CriticalDeliveryController.RetryPolicy(
            "account-final-matching-events",
            attempts,
            "Correct Account Authority, then resume the same topic partition and offset."),
        CLOCK,
        quarantines);
  }

  private int appliedReservationCount() {
    return JdbcTestUtils.countRowsInTableWhere(
        jdbcTemplate,
        "account_service.account_reservations",
        "status = '" + ReservationStatus.RESERVATION_STATUS_APPLIED.name() + "'");
  }

  private int count(String table) {
    return JdbcTestUtils.countRowsInTable(jdbcTemplate, "account_service." + table);
  }

  private byte[] partialMakerPayload() throws IOException {
    try {
      final MatchingEvent event = MatchingEvent.parseFrom(nativeTradePayload());
      return event
          .toBuilder()
          .setTradeExecuted(
              event
                  .getTradeExecuted()
                  .toBuilder()
                  .setMaker(
                      event
                          .getTradeExecuted()
                          .getMaker()
                          .toBuilder()
                          .setLeavesQuantityShares(1)
                          .setResultingState(
                              TradeLegState.TRADE_LEG_STATE_PARTIALLY_FILLED)))
          .build()
          .toByteArray();
    } catch (InvalidProtocolBufferException invalidFixture) {
      throw new IOException("native TRADE_EXECUTED fixture is invalid", invalidFixture);
    }
  }

  private byte[] nativeTradePayload() {
    return MatchingEventFixtures.tradeExecuted().toByteArray();
  }

  private static final class RecordingQuarantineStore implements QuarantineStore {
    private final List<QuarantineEvidence> evidence = new ArrayList<>();

    @Override
    public void save(QuarantineEvidence quarantine) {
      evidence.add(quarantine);
    }

    @Override
    public void markRecovered(String consumerName, DeliveryPosition position,
        long recoveredAtUnixMs) {
      // This test only verifies creation of evidence for the exact blocked record.
    }
  }
}
